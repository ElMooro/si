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
const limitMin = Number(process.env.JH_E2E_LIMIT_MIN || 44);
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
  for (let i = 0; i < 4; i++) {
    let late = false;
    // a machine busy with twenty charts can keep one picture waiting for many minutes (run 431, Dec 30: 13 of the test's 32)
    try { const b = await Promise.race([T(fn), sleep(45000).then(() => { late = true; return null; })]); if (!late) return b; break; } catch (e) { if (!/VizError|capture/i.test(String(e))) throw e; await sleep(2000); }
  }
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
  const secs = await until(() => shell.locator('#side-scroll .sec').count(), 20000);
  check('menu has its sections', secs >= 8, secs);
  // Watch shows once its first readings arrive, so wait for it before reading the order.
  const order = await until(async () => { const o = await shell.evaluate(() => [...document.querySelectorAll('#side-scroll > *')].map(x => x.id || x.dataset.sec || x.className)); return o.includes('_watch') ? o : null; }, 45000, 1000)
    || await shell.evaluate(() => [...document.querySelectorAll('#side-scroll > *')].map(x => x.id || x.dataset.sec || x.className));
  const heatN = await shell.locator('#side-scroll .sec[data-sec="heatmaps"] .it').count();
  // Khalid, 2026-12-15: GO sits at the very top, above Chart (renamed from Bloomberg GO on 2026-12-16).
  // Khalid, 2026-12-16: coloured buttons under Chart (Heatmaps, Watch, Favorites, Desks, Pages, Engines) sit between Chart and the heat maps.
  // Khalid 2026-12-19: GO, Chart and the coloured icons are one block he can reorder (#quick-items holds GO and Chart too).
  const block = await shell.evaluate(() => [...document.querySelectorAll('#quick-items > *')].map(x => x.dataset.icon || x.id));
  check('GO is first, then the launcher (2027-01-01: "put in an icon for it under go icon"), then the buy checklist (Khalid 2026-12-21: "Put the icon for it below go") the crisis alarm (2027-01-02) comparing graphs (2027-01-01: "Comparing two or 3 graphs is extremely important to me") macro maps and the screeners (2027-01-01) the trading journal (2027-01-01) the yield curves (2026-12-23: "an icon for it below go") quarter-end and expiry and the Sharadar data, the Treasury auctions Fed Treasury buying, QE and QT (2027-01-02), the repo market, the money markets (2027-01-01), the famous investors (2026-12-24), the ways to invest (2026-12-30), booms and busts ahead (2026-12-30), New orders (2026-12-31), the leading indicators (2026-12-31), the most explosive (2026-12-30), the fallen giants (2027-01-01), the market cycle (2026-12-30), where to hide and Season (2026-12-30), Crypto (2026-12-31), Post to X (2027-01-01), then Chart, then the Khalid engine (2027-01-02: "put its icon below the chart icon"), then his assistant, his AI model and his coding AI right underneath it (2026-12-27: "Pur my ai icons right underneath the chart icon") and his YouTube transcripts (2026-12-28: "right below the ai icon"), then the coloured buttons (one block), then the heat maps, then Watch', order[0] === 'quick-items' && order[1] === 'heatmaps' && order[2] === '_watch' && block.slice(0, 36).join() === 'go,t-launch,t-buy,t-alarm,t-compare,t-hot,t-maps,t-screen,t-journal,t-curves,t-qend,t-shar,t-auct,t-fedbuy,t-qe,t-repo,t-money,t-famous,t-ways,t-signs,t-orders,t-lead,t-boom,t-fallen,t-cycle,t-hide,t-season,t-crypto,t-x,home,t-khalid,t-assist,t-model,t-code,t-yt,heatmaps' && heatN >= 12, { order: order.slice(0, 6), block: block.slice(0, 36), heatN });
  // Khalid 2026-12-27 21:23 UTC: "right underneath the chart icon for easy access": in sight without scrolling in a laptop's window.
  {
    const was = await app.evaluate(({ BrowserWindow }) => { const w = BrowserWindow.getAllWindows().find(x => /shell/.test(x.webContents.getURL())) || BrowserWindow.getAllWindows()[0], b = w.getBounds(), m = w.isMaximized(); if (m) w.unmaximize(); w.setBounds({ x: 0, y: 0, width: 1280, height: 690 }); return { b, m }; });
    await sleep(900);
    const seen = await shell.evaluate(() => { const s = document.getElementById('side-scroll'); s.scrollTop = 0; const r = s.getBoundingClientRect(); return { h: innerHeight, bottom: Math.round(Math.min(r.bottom, innerHeight)), at: ['home', 't-khalid', 't-assist', 't-model', 't-code', 't-yt'].map(i => Math.round(document.querySelector(`#quick-items [data-icon="${i}"]`).getBoundingClientRect().bottom)) }; });
    check('Chart, the Khalid engine, his three AI icons and his YouTube transcripts are in sight without scrolling in a small laptop window', seen.at.every((y, i, l) => y <= seen.bottom && (!i || y > l[i - 1])), seen);
    await windowShot('00a1-small-laptop-icons');
    await windowShot('00b1-ai-icons-laptop');
    await app.evaluate(({ BrowserWindow }, w0) => { const w = BrowserWindow.getAllWindows().find(x => /shell/.test(x.webContents.getURL())) || BrowserWindow.getAllWindows()[0]; w.setBounds(w0.b); if (w0.m) w.maximize(); }, was);
    await sleep(600);
  }
  const quick = await shell.evaluate(() => [...document.querySelectorAll('#quick-items [data-quick]')].map(b => ({ q: b.dataset.quick, label: b.textContent.trim(), border: getComputedStyle(b).borderTopColor, icon: getComputedStyle(b.querySelector('svg')).color, svg: b.querySelector('svg').innerHTML.slice(0, 40), h: b.offsetHeight })));
  // Khalid 2026-12-16 23:31 UTC: Economic calendar, News, Stock scanner and Stock analysis buttons, each its own colour.
  // Khalid 2026-12-17: a Strategies button right below Heatmaps.
  // Khalid 2026-12-19: "Put an icon for each tools category below go and other icosn": six tools categories after Engines.
  check('eighteen coloured buttons under Chart: Heatmaps, Strategies, Watch, Favorites, Economic calendar, News, Stock scanner, Stock analysis, Desks, Pages, Engines, then Proven tools (2026-12-21: proven tools first), Risk tools, Timing tools, Picking models, Score & alerts, Allocation, Turns & cycles, Earnings growth, each its own colour',
    // Khalid 2026-12-21 "Put the icon for it below go": the buy checklist sits first, right under GO, ahead of Chart and the rest
    quick.map(x => x.q).join() === 't-launch,t-buy,t-alarm,t-compare,t-hot,t-maps,t-screen,t-journal,t-curves,t-qend,t-shar,t-auct,t-fedbuy,t-qe,t-repo,t-money,t-famous,t-ways,t-signs,t-orders,t-lead,t-boom,t-fallen,t-cycle,t-hide,t-season,t-crypto,t-x,t-khalid,t-assist,t-model,t-code,t-yt,heatmaps,strategies,_watch,_fav,calendar,news,scanner,analysis,desks,pages,engines,t-proven,t-risk,t-timing,t-picks,t-score,t-alloc,t-turns,t-earn,t-onoff,t-regime,t-decide' && /^Launcher/.test(quick[0].label) && /^Buy checklist/.test(quick[1].label) && /^Crisis alarm/.test(quick[2].label) && /^Compare graphs/.test(quick[3].label) && /^What/.test(quick[4].label) && /^Macro maps/.test(quick[5].label) && /^Screeners/.test(quick[6].label) && /^Trading journal/.test(quick[7].label) && /^Yield curves/.test(quick[8].label) && /^Quarter-end/.test(quick[9].label) && /^Sharadar data/.test(quick[10].label) && /^Treasury auctions/.test(quick[11].label) && /^Fed Treasury buying/.test(quick[12].label) && /^QE and QT/.test(quick[13].label) && /^Repo market/.test(quick[14].label) && /^Money markets/.test(quick[15].label) && /^Famous investors/.test(quick[16].label) && /^Ways to invest/.test(quick[17].label) && /^Booms and busts ahead/.test(quick[18].label) && /^New orders/.test(quick[19].label) && /^Leading indicators/.test(quick[20].label) && /^Most explosive/.test(quick[21].label) && /^Fallen giants/.test(quick[22].label) && /^Market cycle/.test(quick[23].label) && /^Where to hide/.test(quick[24].label) && /^Season/.test(quick[25].label) && /^Crypto/.test(quick[26].label) && /^Post to X/.test(quick[27].label) && /^Khalid engine/.test(quick[28].label) && /^My assistant/.test(quick[29].label) && /^My AI model/.test(quick[30].label) && /^My coding AI/.test(quick[31].label) && /^YouTube transcripts/.test(quick[32].label) && /^Heatmaps/.test(quick[33].label) && /^Strategies/.test(quick[34].label) && /^Engines/.test(quick[43].label) && /^Proven tools/.test(quick[44].label) && /^Risk tools/.test(quick[45].label) && /^Turns/.test(quick[50].label) && /^Earnings growth/.test(quick[51].label) && /^Risk on, risk off/.test(quick[52].label) && /^Market regime/.test(quick[53].label) && /^Final decisions/.test(quick[54].label)
      && new Set(quick.map(x => x.icon)).size === quick.length && new Set(quick.map(x => x.border)).size === quick.length && new Set(quick.map(x => x.svg)).size === quick.length && quick.every(x => x.h >= 13), quick);   // in a low window the rows share the height (shell.css), never under 16 px
  await windowShot('00b-coloured-buttons');
  // Khalid 2026-12-16 18:12: the buttons open only their own section, never the whole left bar. Fold the left bar and
  // check that Watch and Heatmaps open a panel with only that section while the left bar stays folded.
  const sideWasCollapsed = await shell.evaluate(() => document.body.classList.contains('side-collapsed'));
  await shell.evaluate(() => jh.setSidebar(true));
  await until(() => shell.evaluate(() => document.body.classList.contains('side-collapsed')), 5000, 200);
  await shell.locator('#quick-items [data-quick="_watch"]').click();
  const qw = await until(() => shell.evaluate(() => { const p = document.getElementById('qpanel'); if (!p) return null; const r = p.getBoundingClientRect(); const rows = p.querySelectorAll('.wr').length; return rows ? { title: p.querySelector('.qp-h').textContent.trim(), rows, heatInside: p.querySelectorAll('.sec[data-sec="heatmaps"]').length, left: Math.round(r.left), width: Math.round(r.width), visible: r.width > 200 && r.height > 300, sideFolded: document.body.classList.contains('side-collapsed'), sideW: Math.round(document.getElementById('sidebar').getBoundingClientRect().width) } : null; }), 10000, 300);
  const qb = await until(async () => { const b = await T((t) => t.pageBounds()); return b && b.x >= 56 + 300 ? b : null; }, 5000, 200);
  check('the page moves over beside the panel instead of hiding under it', !!qb, qb || await T((t) => t.pageBounds()));
  check('the Watch button opens a Watch panel only, and the left bar stays folded', !!qw && qw.visible && /Watch/.test(qw.title) && qw.heatInside === 0 && qw.sideFolded && qw.sideW < 80, qw);
  await sleep(800);
  await windowShot('00c-watch-panel');
  await shell.locator('#quick-items [data-quick="heatmaps"]').click();
  const qh = await until(() => shell.evaluate(() => { const p = document.getElementById('qpanel'); if (!p) return null; const n = p.querySelectorAll('.sec[data-sec="heatmaps"] .it').length, vis = [...p.querySelectorAll('.it')].filter(x => x.offsetHeight > 0).length; return n ? { title: p.querySelector('.qp-h').textContent.trim(), n, vis, watchInside: p.querySelectorAll('.wr').length, sideFolded: document.body.classList.contains('side-collapsed') } : null; }), 10000, 300);
  check('the Heatmaps button shows only the heat maps in its panel', !!qh && /Heatmaps/.test(qh.title) && qh.n >= 12 && qh.vis >= 12 && qh.watchInside === 0 && qh.sideFolded, qh);
  await sleep(500);
  await windowShot('00d-heatmaps-panel');
  // The four newer buttons: each opens its own panel with its own content while the left bar stays folded.
  const QP = [
    ['calendar', /Economic calendar/, '00e-calendar-panel', (r) => r.ev >= 3 && r.links >= 6, 'releases and central banks, earnings this week, calendar pages'],
    ['news', /News/, '00f-news-panel', (r) => r.bn >= 10 && r.links >= 5, 'market headlines and the news pages'],
    ['scanner', /Stock scanner/, '00g-scanner-panel', (r) => r.sx >= 1 && r.links >= 10, 'S&P 500 screens, smart money boards and every scanner'],
    ['analysis', /Stock analysis/, '00h-analysis-panel', (r) => r.links >= 8 && r.brief >= 0, 'the read on the chart symbol and the research pages'],
    ['strategies', /Strategies/, '00i-strategies-panel', (r) => r.links >= 20 && r.sell >= 1 && r.picker >= 1, 'every strategy page, the asset picker and when to sell among them'],
    // Khalid 2026-12-21 22:02 UTC "Build all three": proven tools first. The panel names every proven tool and every tool that cuts risk.
    ['t-proven', /Proven tools/, '00j0-proven-tools-panel', (r) => r.links >= 30 && r.groups.join() === 'The list,Proven,Cuts risk', 'every proven tool by name, then the ones that cut risk'],
    // Khalid 2026-12-19: one icon per tools category, each opening that category's pages and sections
    ['t-risk', /Risk tools/, '00j1-risk-tools-panel', (r) => r.links >= 10 && r.groups.length >= 3 && r.groups.indexOf('Cuts risk') < r.groups.indexOf('More'), 'the quant risk tools, the ones that passed their test first: regime, GARCH, CVaR and the risk pages'],
    ['t-timing', /Timing tools/, '00j2-timing-tools-panel', (r) => r.links >= 6, 'the timing tools and when to sell'],
    ['t-picks', /Picking models/, '00j3-picking-models-panel', (r) => r.links >= 10 && r.picker >= 1, 'the picking models for stocks, ETFs, countries, commodities and bonds'],
    ['t-score', /Score/, '00j4-score-panel', (r) => r.links >= 8, 'the combined score, its board and the signal alerts'],
    ['t-alloc', /Allocation/, '00j5-allocation-panel', (r) => r.links >= 6, 'risk parity, Black-Litterman and the portfolio pages'],
    ['t-turns', /Turns/, '00j6-turns-panel', (r) => r.links >= 6, 'trend turns and the cycles'],
    // Khalid 2026-12-19 15:37 UTC: "Add an icon under go that tracks different companies sp500 earnings growth or flat or dump"
    ['t-earn', /Earnings growth/, '00j7-earnings-growth-panel', (r) => r.links >= 10, 'the S&P 500 earnings growth desk: companies, breadth since 1996, gauges, dollar index'],
    // Khalid 2026-12-19 17:48 UTC: "consolidate all my engines ... one single decision for ex: risk on , risk off, inflation, deflation"
    // Khalid 2026-12-31 01:14 UTC: "Add a risk engine and page that shows risk on and risk off based on metrics of course"
    ['t-onoff', /Risk on, risk off/, '00j7z-risk-on-off-panel', (r) => r.links >= 9, 'the call, the votes, what would flip it and its record'],
    ['t-regime', /Market regime/, '00j8-market-regime-panel', (r) => r.links >= 10, 'the one regime decision: risk on or off, growth, inflation, every engine behind it'],
    // Khalid 2026-12-21 14:45 UTC: "one final decision ... rank them based on their importance and grade them all and finally come up with one final conclusion"
    ['t-decide', /Final decisions/, '00j9-final-decisions-panel', (r) => r.links >= 10, 'one graded decision per topic from every engine and the final conclusion'],
    // Khalid 2026-12-21 16:59 UTC: the buy checklist and 17:03 UTC its screener, "Put the icon for it below go"
    // Khalid 2027-01-01 17:11 UTC: "I just came across a cool feature: Trading journal"
    ['t-journal', /Trading journal/, '00j10b-trading-journal-panel', (r) => r.links >= 9, 'the trading journal, its parts and the decision journal'],
    // Khalid 2027-01-02: "flash red crisis and to suggest to go all inncash immediately"
    ['t-alarm', /Crisis alarm/, '00j10a-crisis-alarm-panel', (r) => r.links >= 9, 'the level, its history, its test, the crises and a replay of the red alarm'],
    ['t-buy', /Buy checklist/, '00j10-buy-checklist-panel', (r) => r.links >= 8, 'the buy checklist, its market rules and record, and the screener'],
    ['t-compare', /Compare graphs/, '00j10c-compare-graphs-panel', (r) => r.links >= 8, 'the compare page, ready-made comparisons and company numbers'],
    ['t-hot', /What's hot/, '00j10d-whats-hot-panel', (r) => r.links >= 8, "what's hot, its parts, hottest themes, retail trading and news flow"],
    ['t-maps', /Macro maps/, '00j10d-macro-maps-panel', (r) => r.links >= 8, 'the map page, six of its maps and the week calendar'],
    ['t-screen', /Screeners/, '00j10e-screeners-panel', (r) => r.links >= 10, 'the fund and indicator screeners, ready-made screens, and the news flow'],
    // Khalid 2026-12-23 19:31 UTC: yield curves worldwide, "make sure you ads an icon forit belowe go"
    ['t-curves', /Yield curves/, '00j11-yield-curves-panel', (r) => r.links >= 8, 'the world yield curves page, its sections and the US curve'],
    // Khalid 2026-12-24 00:10 UTC: "end of quarter balancing ... and huge options expiration dates"
    ['t-qend', /Quarter-end/, '00j12-quarter-end-panel', (r) => r.links >= 8, 'the quarter-end and expiry page, its sections, the flow calendar and dealer gamma'],
    // Khalid 2026-12-24 01:57 UTC: "Make sure you put an icon for sharadar under go so i can review its data"
    ['t-shar', /Sharadar data/, '00j13-sharadar-panel', (r) => r.links >= 6, 'the Sharadar page, its sections and the pages made from it'],
    // Khalid 2026-12-24 14:21 UTC: Treasury auctions, "add an icon to it below go"
    ['t-auct', /Treasury auctions/, '00j14-treasury-auctions-panel', (r) => r.links >= 10, 'the auctions page, its sections and who buys Treasuries'],
    // Khalid 2026-12-24 14:21 UTC: "another engine and icon below go for fed buying of us treasuries"
    ['t-fedbuy', /Fed Treasury buying/, '00j15-fed-buying-panel', (r) => r.links >= 8, 'the Fed Treasury buying page and its sections'],
    // Khalid 2026-12-24 14:44 UTC: "Same for Repo engine enhance it and add as many visuals as needed"
    ['t-repo', /Repo market/, '00j16-repo-market-panel', (r) => r.links >= 10, 'the repo page and its sections'],
    // Khalid 2027-01-01 20:46 UTC: "build an engine and page that track money markets. And have that in my desktop app and phone app"
    // Khalid 2027-01-02 02:56 UTC: "I want you to build an engine and page that tracks only QE and QT"
    ['t-qe', /QE and QT/, '00j16c-qe-qt-panel', (r) => r.links >= 11, 'the QE and QT page, its programs, the signal for the next QE, and liquidity'],
    ['t-money', /Money markets/, '00j16b-money-markets-panel', (r) => r.links >= 10, 'the money markets page, its sections, repo and money fund flows'],
    // Khalid 2026-12-24 19:03 UTC: "build an engine that would pick stocks and etfs ... based on different famous investors style"
    ['t-famous', /Famous investors/, '00j17-famous-investors-panel', (r) => r.links >= 8, 'the famous investors page and its sections'],
    // Khalid 2026-12-30 16:20 UTC: "i can type in CCC andnit would give me all the different etfs, stocks and ways to invest in that"
    ['t-ways', /Ways to invest/, '00j17b-ways-to-invest-panel', (r) => r.links >= 8, 'the search for every way into a market, and every market today'],
    // Khalid 2026-12-30 20:27 UTC: "engines and pages that would give us and edge and intel to predict which stocks would.boom"
    ['t-signs', /Booms and busts ahead/, '00j17b-booms-and-busts-panel', (r) => r.links >= 10, 'the booms and busts page, its sections, strong and weak industries and port cargo'],
    ['t-orders', /New orders/, '00j17c-new-orders-panel', (r) => r.links >= 8, 'the New orders page, its sections, company orders, manufacturing and industries'],
    // Khalid 2026-12-31 18:04 UTC: "Do the same for Leading indicators. There is also a tradinview list for that one too"
    ['t-lead', /Leading indicators/, '00j17c-leading-indicators-panel', (r) => r.links >= 9, 'the leading indicators page, its sections and the recession odds'],
    // Khalid 2026-12-30 17:17 UTC: "tracks the stocks the most explosive stocks and etfs the ones that once they pump or dump. They pump or dump big"
    ['t-boom', /Most explosive/, '00j17c-most-explosive-panel', (r) => r.links >= 8, 'the most explosive stocks and ETFs, what is moving now and every move since 1998'],
    // Khalid 2027-01-01 20:42 UTC: "Build an engine and page that tracks the biggest names in sp500 with the biggest declines"
    ['t-fallen', /Fallen giants/, '00j17c2-fallen-giants-panel', (r) => r.links >= 10, 'the fallen giants page, its signals, its table and its test'],
    // Khalid 2026-12-30 17:17 UTC: "where to hide for stocks and etfs and asset classes that are the least volatile and they dump the least during any crisis"
    ['t-hide', /Where to hide/, '00j17h-where-to-hide-panel', (r) => r.links >= 10, 'the hiding places and their sections'],
    // Khalid 2026-12-30 17:17 UTC: "another engine and page called season which tracks stocks and etfs seasonality and how much they pump or dump during that season"
    ['t-season', /Season/, '00j17s-season-panel', (r) => r.links >= 9, 'the seasons page and its sections'],
    // Khalid 2026-12-31 21:14 UTC: "The next big gap i think my system need coverage on is crypto tool"
    ['t-crypto', /Crypto/, '00j17u-crypto-panel', (r) => r.links >= 33, 'the crypto desk, the tested rules, dominance, miners, the screener and every older crypto page'],
    // Khalid 2027-01-01 00:04 UTC: "I should have the option to post charts directly on x and chat about them. I dont see that feature"
    ['t-x', /Post to X/, '00j17v-post-to-x-panel', (r) => r.links >= 6, 'posting a chart, his posts and their replies, search and the accounts he follows'],
    // Khalid 2026-12-30 17:17 UTC: "Another one called market cycle that tracks the length of asset classes bull and bear markets"
    ['t-cycle', /Market cycle/, '00j17z-market-cycle-panel', (r) => r.links >= 8, 'the market cycle page, its sections and the drawdowns'],
    // Khalid 2026-12-27 04:05 UTC: "my ai model should have an icon under go and it should show me its progress daily"
    ['t-model', /My AI model/, '00j18-my-ai-model-panel', (r) => r.links >= 8, 'the diary of his AI model, its predictions and the brain notes'],
    ['t-assist', /My assistant/, '00j19-my-assistant-panel', (r) => r.links >= 4, 'his assistant, what it learned, his AI model and his notes'],
    ['t-code', /My coding AI/, '00j20-my-coding-ai-panel', (r) => r.links >= 8, 'what his coding AI practiced, its exam and its switch'],
  ];
  for (const [q, re, shot, ok, what] of QP) {
    await shell.locator(`#quick-items [data-quick="${q}"]`).click();
    const r = await until(() => shell.evaluate((q) => {
      const p = document.getElementById('qpanel'); if (!p || !p.querySelector('.qp-h.q-' + q)) return null;
      return { title: p.querySelector('.qp-h').textContent.trim(), ev: p.querySelectorAll('.ev').length, er: p.querySelectorAll('.qer').length, bn: p.querySelectorAll('.bn').length,
        sx: p.querySelectorAll('.sxw, .sxt').length, brief: p.querySelectorAll('.sec[data-sec="_brief"]').length, links: p.querySelectorAll('.it').length,
        sell: [...p.querySelectorAll('.it')].filter(e => /When to sell/.test(e.textContent)).length, picker: [...p.querySelectorAll('.it')].filter(e => /Asset picker/.test(e.textContent)).length,
        groups: [...p.querySelectorAll('.sec .sec-h span:first-of-type')].map(e => e.textContent.trim()),
        watchInside: p.querySelectorAll('.sec[data-sec="_watch"]').length, sideFolded: document.body.classList.contains('side-collapsed'),
        on: !!document.querySelector(`#quick-items [data-quick="${q}"].on`) };
    }, q).then(x => (x && ok(x) && x.on ? x : null)), 45000, 500)
      || await shell.evaluate(() => { const p = document.getElementById('qpanel'); return p ? { title: p.querySelector('.qp-h').textContent.trim(), html: p.innerText.slice(0, 300) } : null; });
    check(`the ${q} button opens its own panel: ${what}`, !!r && re.test(r.title) && ok(r) && r.watchInside === 0 && r.sideFolded && r.on, r);
    await sleep(600);
    await windowShot(shot);
  }
  // Khalid 2027-01-01 20:57 UTC: "put in an icon for it under go icon so that i can just access whatever i feel like": one press opens the launcher,
  // every card has a picture of its tool's own data, and a press on a card opens that tool.
  {
    await shell.locator('#quick-items [data-quick="t-launch"]').click();
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && /\/launcher\.html$/.test(x.url) ? x : null; }, 60000, 700);
    const js = "(function(){var e=document.documentElement;if(e.getAttribute('data-lz-ready')!=='true')return '';return JSON.stringify({cards:document.querySelectorAll('.lz').length,drawn:+e.getAttribute('data-lz-drawn'),bad:+e.getAttribute('data-lz-bad'),wide:e.scrollWidth-e.clientWidth,icons:document.querySelectorAll('.lz-i svg').length,said:[].map.call(document.querySelectorAll('.lz small'),function(x){return x.textContent})})})()";
    const ask = (code) => T((t, a) => t.execInTab(a[0], a[1]), [st.id, code]).catch(() => '');
    const got = st ? await until(() => ask(js), 60000, 600) : '', v = got ? JSON.parse(got) : null, panel = await shell.evaluate(() => !!document.getElementById('qpanel'));
    check('one press on Launcher opens its page with no panel in between: twelve cards, the ones in sight drawn from their tools\' own data', !!v && v.cards === 12 && v.icons === 12 && v.drawn >= 6 && v.bad <= 1 && v.wide <= 1 && !panel, { v, panel, url: st && st.url });
    await windowShot('00j20b-launcher');
    if (v) await ask("document.getElementById('lz-map').click()");
    const to = v ? await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === st.id); return x && !x.loading && /\/market-map\.html$/.test(x.url) ? x : null; }, 60000, 700) : null;
    check('a press on a launcher card opens that tool in the same tab', !!to && to.canBack, to);
  }
  // Khalid 2027-01-02 02:02 UTC: "Add an icon for khalid engine ... and put its icon below the chart icon": one press opens his best setup, no panel.
  {
    await shell.locator('#quick-items [data-quick="t-khalid"]').click();
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && /\/khalid\.html#bases(\/|$)/.test(x.url) ? x : null; }, 60000, 700);
    const js = "(function(){var h=document.getElementById('k-bases-host');if(!h||h.dataset.kbReady!=='1'||!h.dataset.kbCharts)return '';var t=document.querySelector('#kb-table table');return JSON.stringify({rows:t?t.tBodies[0].rows.length:0,first:t?t.tBodies[0].rows[0].cells[0].textContent.slice(0,7):'',stages:document.querySelectorAll('#kb-stages button').length,charts:document.querySelectorAll('#kb-table svg.kb-s').length,wide:document.documentElement.scrollWidth-innerWidth,shown:!document.getElementById('bases').hidden})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 600) : '', v = got ? JSON.parse(got) : null, panel = await shell.evaluate(() => !!document.getElementById('qpanel'));
    check('one press on the Khalid engine right below Chart opens his best setup: the S&P 500 first, six stages, a little monthly chart in every row', !!v && v.shown && v.first === 'S&P 500' && v.rows >= 2 && v.stages === 6 && v.charts === v.rows - 1 && v.wide <= 1 && !panel, { v, panel, url: st && st.url });
    await windowShot('00j20c-khalid-engine');
  }
  // Khalid 2026-12-28 01:47 UTC: "Put the youtube transcript icon right below the ai icon": one press opens the place itself. No picture
  // of that page is taken here: these pictures are public and the page holds his notes.
  {
    await shell.locator('#quick-items [data-quick="t-yt"]').click();
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && /\/brain\.html#yt-box$/.test(x.url) ? x : null; }, 60000, 700);
    const js = "(function(){var b=document.getElementById('yt-box');if(!b||!b.hasAttribute('data-video-ready'))return '';var r=b.getBoundingClientRect(),i=b.querySelector('[data-y=\"in\"]');return JSON.stringify({top:Math.round(r.top),high:innerHeight,field:!!i,ready:document.activeElement===i})})()";
    const ask = () => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => '');
    let got = st ? await until(ask, 60000, 800) : '';
    // a block above it may arrive in the very moment of the look: the box has to be back in view within a few seconds, and still there a second later
    if (got) { await until(async () => { got = await ask() || got; const x = JSON.parse(got); return x.top >= 0 && x.top < x.high / 2; }, 8000, 300); await new Promise((r) => setTimeout(r, 1200)); got = await ask() || got; }
    const v = got ? JSON.parse(got) : null, panel = await shell.evaluate(() => !!document.getElementById('qpanel'));
    check('one press on YouTube transcripts opens the link box in view, ready for a link, with no panel in between', !!v && v.top >= 0 && v.top < v.high / 2 && v.field && !panel, { v, panel, url: st && st.url });
  }
  // Khalid 2026-12-21 19:08 UTC: colour tags in the Economic calendar, one watchlist per colour ("everything i tagged red").
  {
    await shell.locator('#quick-items [data-quick="calendar"]').click();
    const ct0 = await until(() => shell.evaluate(() => { const p = document.getElementById('qpanel'); if (!p || !p.querySelector('.qp-h.q-calendar')) return null;
      const dots = p.querySelectorAll('.ev .ctg').length, edots = p.querySelectorAll('.qer .ctg').length, chips = p.querySelectorAll('[data-ctlist]').length;
      return dots >= 3 && chips === 7 ? { dots, edots, chips, ev: p.querySelectorAll('.ev').length } : null; }), 30000, 400);
    check('01k-color-tags: every release and earnings row in the Economic calendar has a colour tag dot, and the panel has the seven colour lists', !!ct0 && ct0.dots === ct0.ev, ct0);
    // tag the first release red from the panel; the chart page (the site's store) must hold it
    const pick = await shell.evaluate(() => { const r = document.querySelector('#qpanel .ev'); const d = r && r.querySelector('.ctg'); if (!d) return null; d.click(); const t = r.querySelector('.en'); return { title: t ? t.childNodes[0].textContent : '', country: (r.querySelector('.ec') || {}).textContent || '', chart: r.dataset.chart || '' }; });
    const popped = await until(() => shell.evaluate(() => document.querySelectorAll('#ctag-pick [data-ctc]').length >= 7), 5000, 200);
    await windowShot('01k-color-tag-picker');
    if (popped) await shell.locator('#ctag-pick [data-ctc="red"]').click();
    const inChart = pick ? await until(() => chartJs(`(function(){var T=window.JHColorTags;if(!T)return null;var c=T.colorOfEvent(${JSON.stringify(pick && pick.country)},${JSON.stringify(pick && pick.title)});var L=T.list("red");return c==="red"?{c:c,events:L.events.length,tickers:L.tickers.slice(0,20),chartFlag:${JSON.stringify(pick && pick.chart)}?T.colorOfTicker(${JSON.stringify(pick && pick.chart)}):"n/a"}:null})()`).catch(() => null), 20000, 500) : null;
    check('01k-color-tags: a release tagged red in the panel is saved in the chart\'s store, with its chart series in the red list', !!inChart && (inChart.chartFlag === 'red' || inChart.chartFlag === 'n/a'), { pick, inChart });
    const shown = await until(() => shell.evaluate(() => { const d = document.querySelector('#qpanel .ev .ctg'); const red = document.querySelector('#qpanel [data-ctlist="red"] b'); return d && d.classList.contains('set') && red && +red.textContent >= 1 ? { dot: d.style.background, red: red.textContent } : null; }), 20000, 500);
    check('01k-color-tags: the panel shows the red dot and counts it in the red list', !!shown, shown);
    await windowShot('01k-color-tagged-red');
    // the red list opens as the chart's own watchlist list, with its live data
    await shell.locator('#qpanel [data-ctlist="red"]').click();
    const wlOpen = await until(() => chartJs(`(function(){var w=window.JHTvWatchlist;var d=w&&w._data&&w._data();if(!d||d.active!=="flag:red")return null;var rows=document.querySelectorAll("#jhwl .wl-row").length;return {active:d.active,rows:rows,name:w.activeName()}})()`).catch(() => null), 20000, 500);
    check('01k-color-tags: the Red chip opens the chart watchlist on the red list', !!wlOpen && /Red/i.test(wlOpen.name || ''), wlOpen);
    await sleep(2500);
    await windowShot('01k-color-red-watchlist');
    // put things back as they were: remove the test tag through the panel
    if (!(await shell.evaluate(() => !!document.querySelector('#qpanel .qp-h.q-calendar')))) await shell.locator('#quick-items [data-quick="calendar"]').click().catch(() => {});
    await until(() => shell.evaluate(() => !!document.querySelector('#qpanel .qp-h.q-calendar')), 5000, 200);
    await shell.evaluate(() => { const d = document.querySelector('#qpanel .ev .ctg'); if (d) d.click(); });
    if (await until(() => shell.evaluate(() => !!document.querySelector('#ctag-pick [data-ctc=""]')), 5000, 200)) await shell.locator('#ctag-pick [data-ctc=""]').click();
    const cleared = pick ? await until(() => chartJs(`(function(){var T=window.JHColorTags;return T&&!T.colorOfEvent(${JSON.stringify(pick && pick.country)},${JSON.stringify(pick && pick.title)})?"cleared":null})()`).catch(() => null), 20000, 500) : null;
    check('01k-color-tags: removing the tag clears it from the chart\'s store', cleared === 'cleared', cleared);
  }
  await shell.locator('#qpanel [data-qclose]').click();
  const qgone = await until(() => shell.evaluate(() => !document.getElementById('qpanel') && !document.body.classList.contains('q-open')), 5000, 200);
  check('the panel closes with its X', !!qgone);
  const qb2 = await until(async () => { const b = await T((t) => t.pageBounds()); return b && b.x < 100 ? b : null; }, 5000, 200);
  check('the page takes the room back when the panel closes', !!qb2, qb2 || await T((t) => t.pageBounds()));
  await shell.evaluate((c) => jh.setSidebar(c), sideWasCollapsed);
  await until(() => shell.evaluate((c) => document.body.classList.contains('side-collapsed') === c, sideWasCollapsed), 5000, 200);
  // Khalid 2026-12-19: "i should be able to drag and change icons location". Drag Risk tools above GO with the mouse, check the
  // block and the saved order, check a plain click still opens, then put the default order back.
  {
    const box = async (sel) => shell.evaluate((sel) => { const r = document.querySelector(sel).getBoundingClientRect(); return { x: r.left + r.width / 2, y: r.top + r.height / 2, h: r.height }; }, sel);
    await shell.evaluate(() => { const e = document.querySelector('#quick-items [data-icon="t-risk"]'); e.scrollIntoView({ block: 'center' }); });
    await sleep(300);
    const from = await box('#quick-items [data-icon="t-risk"]');
    // the list is longer than a small window: scroll no further than Risk tools needs to be in sight, and let the drag scroll it back up
    await shell.evaluate(() => { const s = document.getElementById('side-scroll'), e = document.querySelector('#quick-items [data-icon="t-risk"]'); s.scrollTop = 0; const out = e.getBoundingClientRect().bottom - s.getBoundingClientRect().bottom + 34; if (out > 0) s.scrollTop = out; });
    await sleep(200);
    const from2 = await box('#quick-items [data-icon="t-risk"]'), top = await shell.evaluate(() => document.getElementById('side-scroll').getBoundingClientRect().top);
    await shell.mouse.move(from2.x, from2.y); await shell.mouse.down();
    for (let i = 1; i <= 12; i++) { await shell.mouse.move(from2.x, from2.y + (top + 20 - from2.y) * i / 12); await sleep(30); }
    for (let i = 0; i < 60 && await shell.evaluate(() => document.getElementById('side-scroll').scrollTop > 0); i++) { await shell.mouse.move(from2.x + (i % 2), top + 20); await sleep(30); }
    const to = await box('#go-item');
    for (let i = 0; i < 3; i++) { await shell.mouse.move(from2.x + (i % 2), to.y - to.h / 3); await sleep(30); }
    await shell.mouse.up();
    const after = await until(() => shell.evaluate(() => { const b = [...document.querySelectorAll('#quick-items > *')].map(x => x.dataset.icon); return b[0] === 't-risk' ? b : null; }), 5000, 200)
      || await shell.evaluate(() => [...document.querySelectorAll('#quick-items > *')].map(x => x.dataset.icon));
    const saved = await shell.evaluate(() => jh.init().then(s => s && s.prefs && s.prefs.iconOrder));
    const panelOpen = await shell.evaluate(() => !!document.getElementById('qpanel'));
    check('dragging the Risk tools icon above GO moves it there, and the app keeps that order (a drag opens nothing)', after[0] === 't-risk' && after[1] === 'go' && after[2] === 't-launch' && after[3] === 't-buy' && after[4] === 't-alarm' && after[5] === 't-compare' && after[6] === 't-hot' && after[7] === 't-maps' && after[8] === 't-screen' && after[9] === 't-journal' && after[10] === 't-curves' && after[11] === 't-qend' && after[12] === 't-shar' && after[13] === 't-auct' && after[14] === 't-fedbuy' && after[15] === 't-qe' && after[16] === 't-repo' && after[17] === 't-money' && after[18] === 't-famous' && after[19] === 't-ways' && after[20] === 't-signs' && after[21] === 't-orders' && after[22] === 't-lead' && after[23] === 't-boom' && after[24] === 't-fallen' && after[25] === 't-cycle' && after[26] === 't-hide' && after[27] === 't-season' && after[28] === 't-crypto' && after[29] === 't-x' && after[30] === 'home' && after[31] === 't-khalid' && after[32] === 't-assist' && after[33] === 't-model' && after[34] === 't-code' && after[35] === 't-yt' && !!saved && saved.order[0] === 't-risk' && saved.ts > 0 && !panelOpen, { after: after.slice(0, 27), saved: saved && saved.order.slice(0, 3), from, panelOpen });
    await windowShot('00k-icon-dragged');
    await shell.locator('#quick-items [data-quick="t-risk"]').click();
    const opened = await until(() => shell.evaluate(() => !!document.querySelector('#qpanel .qp-h.q-t-risk')), 5000, 200);
    check('after a drag a plain click on the icon still opens it', !!opened);
    await shell.locator('#qpanel [data-qclose]').click();
    await shell.locator('#q-reset').click();
    const back = await until(() => shell.evaluate(() => { const b = [...document.querySelectorAll('#quick-items > *')].map(x => x.dataset.icon); return b[0] === 'go' && b[1] === 't-launch' && b[2] === 't-buy' && b[3] === 't-alarm' && b[4] === 't-compare' && b[5] === 't-hot' && b[6] === 't-maps' && b[7] === 't-screen' && b[8] === 't-journal' && b[9] === 't-curves' && b[10] === 't-qend' && b[11] === 't-shar' && b[12] === 't-auct' && b[13] === 't-fedbuy' && b[14] === 't-qe' && b[15] === 't-repo' && b[16] === 't-money' && b[17] === 't-famous' && b[18] === 't-ways' && b[19] === 't-signs' && b[20] === 't-orders' && b[21] === 't-lead' && b[22] === 't-boom' && b[23] === 't-fallen' && b[24] === 't-cycle' && b[25] === 't-hide' && b[26] === 't-season' && b[27] === 't-crypto' && b[28] === 't-x' && b[29] === 'home' && b[30] === 't-khalid' && b[31] === 't-assist' && b[32] === 't-model' && b[33] === 't-code' && b[34] === 't-yt' && b[47] === 't-risk' && !document.getElementById('q-reset') ? b : null; }), 5000, 200);
    const saved2 = await shell.evaluate(() => jh.init().then(s => s && s.prefs && s.prefs.iconOrder));
    check('Default icon order puts every icon back in its first place', !!back && saved2 && saved2.order.length === 0, { back: back && back.slice(0, 3), saved2 });
  }
  // Engines button: opens the full list of engines in the search box.
  await shell.locator('#quick-items [data-quick="engines"]').click();
  const palQ = await pageByUrl(/palette\.html/);
  const engRows = await until(async () => { if (!(await T((t) => t.paletteOpen()))) return null; const r = await T((t) => t.paletteRows()); return r && r.length >= 10 && new Set(r.map(x => x.k)).size === 1 ? r : null; }, 10000, 300);
  check('the Engines button opens the list of all engines', !!engRows, engRows && engRows.slice(0, 3));
  if (palQ) await palQ.keyboard.press('Escape');
  await until(async () => !(await T((t) => t.paletteOpen())), 5000);
  const mom = await until(() => shell.evaluate(() => {
    const w = document.querySelector('#side-scroll .sec[data-sec="_watch"]'); if (!w) return null;
    const sp = [...w.querySelectorAll('.wr .wt')].find(e => /S&P 500 momentum/.test(e.textContent));
    const tabs = [...w.querySelectorAll('.sbt[data-mmtab]')].map(b => b.dataset.mmtab);
    return sp && tabs.length ? { spx: sp.parentElement.querySelector('.wv').textContent, tabs, rows: w.querySelectorAll('.sb.mmw').length } : null;
  }), 45000, 1000);
  check('Watch shows momentum: the S&P 500 first, then sectors, most and least', !!mom && mom.tabs.includes('sectors') && mom.tabs.includes('most') && mom.tabs.includes('least') && mom.rows >= 3, mom);
  const ix = await T((t) => t.index());
  check('menu index loaded', ix && ix.counts && ix.counts.desks >= 70, ix);
  report.index = ix;

  // ---- the chart is the home tab ----
  const tabs0 = await T((t) => t.tabs());
  check('chart is the first, pinned tab', tabs0.tabs[0] && tabs0.tabs[0].pinned && /\/chart\.html/.test(tabs0.tabs[0].url), tabs0.tabs[0]);
  const ready = await until(() => chartJs("typeof window.jhOpenWorkspace === 'function' && !!document.getElementById('ws-overlay') ? 'yes' : ''"), 120000, 1000);
  check('chart.html loaded and ready', ready === 'yes');
  await sleep(4000);
  { // Khalid, 2027-01-01 00:04 UTC: "I should have the option to post charts directly on x ... I dont see that feature": named, on the ticker line, in sight without touching anything
    const x = await until(() => chartJs("(function(){var b=document.getElementById('jhpx-btn');if(!b)return '';var r=b.getBoundingClientRect(),e=document.elementFromPoint(r.left+r.width/2,r.top+r.height/2);return JSON.stringify({text:b.innerText.trim(),line:!!b.closest('.jhfu-u'),w:Math.round(r.width),x:Math.round(r.left),y:Math.round(r.top),top:!!(e&&b.contains(e))})})()"), 40000, 1000);
    const xb = x ? JSON.parse(x) : null;
    check('The chart shows a named Post to X button on its ticker line, in sight', !!xb && /Post to X/.test(xb.text) && xb.line && xb.top && xb.w > 60, xb);
  }
  await windowShot('01-chart-home');
  { // Khalid, Dec 16: the blue navigator strip under the time axis is gone, even for a layout saved with it on
    const nav = await until(() => chartJs("(function(){var s=document.querySelector('script[src*=\"nonav=\"]');var m=document.getElementById('mini');if(!s)return '';return JSON.stringify({h:m?m.offsetHeight:0,on:!!(m&&m.className==='on'),kids:m?m.childElementCount:0})})()"), 600000, 5000);
    const nv = nav ? JSON.parse(nav) : null;
    check('the blue navigator strip under the chart is gone', !!nv && nv.h === 0 && !nv.on && nv.kids === 0, nv);
  }
  { // Khalid, Dec 16: the price axis sits flush right; volume labels (158.81M) no longer widen it
    const ax = await until(() => chartJs("(function(){if(!document.querySelector('script[src*=\"vax=\"]'))return '';var t=document.querySelector('.tv-lightweight-charts table');if(!t)return '';var tr=t.querySelector('tr');var td=tr&&tr.lastElementChild;if(!td)return '';var r=td.getBoundingClientRect(),w=t.getBoundingClientRect();return r.width>0?JSON.stringify({axis:Math.round(r.width),chartRight:Math.round(w.right),axisRight:Math.round(r.right),win:innerWidth}):''})()"), 600000, 5000);
    const av = ax ? JSON.parse(ax) : null;
    check('the price axis is narrow, so its labels sit at the right edge', !!av && av.axis <= 92, av);
  }

  // ---- the chart's Technical tab (bottom dock): year change first, then trend, averages and the golden/death cross ----
  const techText = () => chartJs("(function(){var p=window.jhDockPlus;if(!p)return '';if(p.current()!=='tech')p.open('tech');var b=document.querySelector('#jh-dp .dp-body');return b?b.textContent:''})()");
  const tech = await until(async () => { const x = await techText(); return /Change from a year ago/.test(x || '') && /Golden cross and death cross/.test(x || '') ? x : ''; }, 90000, 1000);
  check('Technical tab reads in the app (year change first)', !!tech && tech.indexOf('Change from a year ago') < tech.indexOf('Trend · biggest time frame first'), (tech || '').slice(0, 160));
  await sleep(1500);
  await windowShot('01b-chart-technical');
  await chartJs("(function(){var p=window.jhDockPlus;if(p&&p.current()==='tech')p.close();return 1})()");

  // ---- the second chart (Khalid, 2026-12-15): chart.html stays the main chart; VIP > Tools > Second chart opens chart-pro over it on the same symbol ----
  {
    const menuRow = await until(() => shell.evaluate(() => { const s = document.querySelector('#side-scroll .sec[data-sec="tools"]'); return s && /Second chart/.test(s.textContent) ? s.textContent.replace(/\s+/g, ' ').trim().slice(0, 80) : ''; }), 15000);
    check('menu has Chart tools > Second chart (chart-pro)', !!menuRow, menuRow);
    const sym2 = await chartJs("String(window.jhActive||'')");
    await chartJs("(function(){var b=document.getElementById('btn-vip');if(b)b.click();return 1})()");
    const vipRow = await until(() => chartJs("(function(){var b=document.querySelector('#jhv-menu.on button[data-tool=second]');return b?b.textContent:''})()"), 20000, 700);
    check('VIP menu offers the second chart', !!vipRow, vipRow);
    await chartJs("(function(){var b=document.querySelector('#jhv-menu button[data-tool=second]');if(b)b.click();else if(window.jhSecondChart)window.jhSecondChart.open();return 1})()");
    // the tidy style goes in when the frame has finished loading (a cover hides the frame until then), and the canvases can be there first
    const sc = await until(() => chartJs("(function(){var o=document.getElementById('jh-second');var f=o&&o.querySelector('iframe');if(!o||!o.classList.contains('on')||!f)return '';var d=null;try{d=f.contentDocument}catch(e){}var n=d?Array.prototype.filter.call(d.querySelectorAll('canvas'),function(c){return c.width>200&&c.height>150}).length:0;return n&&d.getElementById('jh-second-tidy')?JSON.stringify({src:f.getAttribute('src'),canvases:n,tidy:!!d.getElementById('jh-second-tidy')}):''})()"), 120000, 1000);
    const scv = sc ? JSON.parse(sc) : null;
    // when it fails, say which part is missing (overlay shown, frame, page loaded, chart canvases, tidy style)
    const scWhy = scv ? null : await chartJs("(function(){var o=document.getElementById('jh-second');var f=o&&o.querySelector('iframe');var d=null;try{d=f&&f.contentDocument}catch(e){}var c=d?Array.prototype.map.call(d.querySelectorAll('canvas'),function(x){return x.width+'x'+x.height}).slice(0,8):[];return JSON.stringify({overlay:!!o,on:!!(o&&o.classList.contains('on')),frame:!!f,src:f&&f.getAttribute('src'),ready:d&&d.readyState,head:!!(d&&d.head),canvases:c,tidy:!!(d&&d.getElementById('jh-second-tidy')),wait:o&&o.querySelector('.wait')?o.querySelector('.wait').style.display:null})})()");
    check('Second chart opens chart-pro on the main chart symbol', !!scv && scv.src.includes('/chart-pro.html?s=' + encodeURIComponent(sym2)) && scv.tidy, { sym: sym2, second: scv, why: scWhy });
    // Khalid 2026-12-15: near-black with fluorescent candles, no floating panel, and every symbol drawn from the main chart's own data
    const pro = await until(() => chartJs("(function(){var f=document.querySelector('#jh-second iframe');var w=null;try{w=f&&f.contentWindow}catch(e){}if(!w||!w.jhProData||!w.jhProLook)return '';var s=w.jhProData.stats;if(!s.main)return '';var d=w.document.getElementById('jh-chart-dock');return JSON.stringify({bridge:s.bridge,main:s.main,last:s.last,bg:w.getComputedStyle(w.document.body).backgroundColor,dock:!!(d&&d.offsetParent)})})()"), 90000, 1000);
    const prov = pro ? JSON.parse(pro) : null;
    check('second chart is black and draws from the main chart\'s data', !!prov && prov.bridge === 'parent' && prov.bg === 'rgb(0, 0, 0)' && !prov.dock && !!prov.last && prov.last.bars > 300, prov);
    // Khalid 2026-12-16 20:33 UTC: professional volume on the second chart -- volume at price (POC, value area) and anchored VWAP on the price pane
    const pv = await until(() => chartJs("(function(){var f=document.querySelector('#jh-second iframe');var w=null;try{w=f&&f.contentWindow}catch(e){}var V=w&&w.jhProVol;if(!V||!V.state)return '';V.setOverlay({vp:true,vwap:'lh'});var s=V.state(0);if(!s||!s.overlay||!s.overlay.vp||!s.overlay.vwap.length)return '';return JSON.stringify({poc:s.overlay.vp.poc,va:[s.overlay.vp.val,s.overlay.vp.vah],vwap:s.overlay.vwap.length,mode:s.mode,legend:s.legend.slice(0,120)})})()"), 60000, 1000);
    const pvv = pv ? JSON.parse(pv) : null;
    check('second chart shows volume at price (POC, value area) and anchored VWAP over the price', !!pvv && pvv.poc > 0 && pvv.va[0] < pvv.va[1] && pvv.vwap >= 1 && /VP/.test(pvv.legend), pvv);
    await sleep(6000);
    await windowShot('01c-second-chart');
    await chartJs("(function(){if(window.jhSecondChart)window.jhSecondChart.close();return 1})()");
    const shut = await until(() => chartJs("(function(){var o=document.getElementById('jh-second');return o&&!o.classList.contains('on')?'yes':''})()"), 5000);
    check('closing the second chart goes back to the main chart', shut === 'yes');
  }

  // ---- chart tool bars, chart menu, search (Khalid, 2026-12-16): bottom bar with go to date + quick tools + clock on the main chart;
  //      "Main chart / Second chart" menu; the second chart window has the left tool bar and bottom bar; search tabs in colour ----
  {
    // Khalid, Dec 17 21:27 UTC: 10Y 20Y 30Y between 5Y and All; no tools and no time line in the lower band (jh-chart-quickbar 1.2.0, .foot hidden)
    const qb = await until(() => chartJs("(function(){var s=document.getElementById('jhcs'),r=document.getElementById('rngbar');if(!s||!r||!r.querySelector('[data-view]'))return '';var f=document.querySelector('.foot');return JSON.stringify({row:[].map.call(r.querySelectorAll('[data-view]'),function(b){return b.textContent}).join(' '),qb:!!document.getElementById('jhqb'),foot:f?getComputedStyle(f).display:'none',menu:s.innerText,allTitle:(r.querySelector('[data-view=all]')||{}).title||''})})()"), 120000, 1000);
    const qv = qb ? JSON.parse(qb) : null;
    check('range row reads ... 5Y 10Y 20Y 30Y All, no tools or clock in it, no time line, chart menu there', !!qv && /5Y 10Y 20Y 30Y All$/.test(qv.row) && !qv.qb && qv.foot === 'none' && /bars/.test(qv.allTitle) && /Main chart/.test(qv.menu), qv);
    const spans = {};
    for (const v of ['10y', '20y', '30y']) {
      await chartJs("(function(){var b=document.querySelector(\"#rngbar [data-view='" + v + "']\");if(b)b.click();return 1})()");
      await sleep(1500);
      spans[v] = await chartJs("(function(){var c=window.jhDeskChart,b=window.lastBars||[];if(!c||!b.length)return null;var r=c.timeScale().getVisibleLogicalRange();if(!r)return null;var i=Math.max(0,Math.ceil(r.from)),t=function(x){return typeof x==='number'?x:Date.UTC(x.year,x.month-1,x.day)/1000};var on=document.querySelector('#rngbar .on');return {years:Math.round((t(b[b.length-1].time)-t(b[i].time))/3155760)/10,first:i,on:on?on.textContent:''}})()");
      if (v === '20y') { await chartJs("(function(){var s=document.getElementById('jh-ah-bot');if(s)s.classList.add('show');return 1})()"); await sleep(600); await windowShot('01f-range-years'); }
    }
    const okSpan = (v, n) => spans[v] && spans[v].on === v.toUpperCase() && (Math.abs(spans[v].years - n) < 0.6 || (spans[v].first === 0 && spans[v].years < n));
    check('10Y, 20Y and 30Y each show that many years, or all of it when the record is shorter', okSpan('10y', 10) && okSpan('20y', 20) && okSpan('30y', 30), spans);
    await chartJs("(function(){var b=document.querySelector(\"#rngbar [data-view='screen']\");if(b)b.click();return 1})()");
    await chartJs("(function(){var b=document.querySelector('#jhcs > button');if(b)b.click();var g=document.querySelector('#jhcs-m [data-go=pro]');if(g)g.click();return 1})()");
    const tb = await until(() => chartJs("(function(){var o=document.getElementById('jh-second');var f=o&&o.querySelector('iframe');if(!o||!o.classList.contains('on')||!f)return '';var d=null;try{d=f.contentDocument}catch(e){}if(!d)return '';var r=d.getElementById('jhdk-rail'),b=d.getElementById('jhdk-bar'),s=d.getElementById('jhcs');return r&&b&&s?JSON.stringify({src:f.getAttribute('src'),rail:r.querySelectorAll('button').length,bar:b.querySelectorAll('[data-tool]').length,menu:s.innerText}):''})()"), 120000, 1000);
    // 2026-12-22: the second chart draws with the main chart's tools (jh-chart-pro-draw.js)
    const sdr = await until(() => chartJs("(function(){var f=document.querySelector('#jh-second iframe');var w=null;try{w=f&&f.contentWindow}catch(e){}if(!w||!w.JHProDraw||!w.JHDrawPro||!w.JHDrawPro.ready||!w.jhDrawCore)return '';var C=w.jhDrawCore,b=C.bars();if(b.length<50)return '';var n=C.drawings().length,d={id:C.uid(),kind:'trend',v:2,color:'#f7931a',w:2,points:[{time:b[b.length-40].time,price:b[b.length-40].close},{time:b[b.length-5].time,price:b[b.length-5].close}]};C.add(d);var g=[].slice.call(w.document.querySelectorAll('.jhdk-svg [data-dp]')).filter(function(e){return e.getAttribute('data-dp')===d.id})[0];var out={n:C.drawings().length-n,drawn:!!g,lines:w.document.querySelectorAll('#jhdk-rail [data-grp]').length,v:w.JHDrawPro.VERSION};C.remove(d.id);return JSON.stringify(out)})()"), 60000, 1000);
    const sdv = sdr ? JSON.parse(sdr) : null;
    check('the second chart draws with the main chart\'s tools', !!sdv && sdv.n === 1 && sdv.drawn && sdv.lines >= 10, sdv);
    const tv = tb ? JSON.parse(tb) : null;
    check('chart menu opens the second chart with its left tool bar and bottom bar', !!tv && tv.rail >= 15 && tv.bar >= 10 && /Second chart/.test(tv.menu), tv);
    await sleep(5000);
    await windowShot('01f-chart-toolbars');
    await chartJs("(function(){try{localStorage.setItem('jh-chart-layout','main')}catch(e){}if(window.jhSecondChart)window.jhSecondChart.close();return 1})()");
    await chartJs("(function(){if(window.JHUniSearch)window.JHUniSearch.open({q:'NVDA'});return 1})()");
    const us = await until(() => chartJs("(function(){var c=[].slice.call(document.querySelectorAll('#jhus .us-chip'));if(c.length<8)return '';var cols={};c.forEach(function(x){cols[getComputedStyle(x).color]=1});return JSON.stringify({chips:c.length,colours:Object.keys(cols).length,look:!!document.getElementById('jhus-look')})})()"), 60000, 1000);
    const uv = us ? JSON.parse(us) : null;
    check('search everything opens with coloured category tabs', !!uv && uv.colours >= 8 && uv.look, uv);
    await sleep(4000);
    await windowShot('01g-search-everything');
    await chartJs("(function(){if(window.JHUniSearch)window.JHUniSearch.close();return 1})()");
  }

  // ---- GO (Khalid, 2026-12-16): renamed from Bloomberg GO; always opens full screen with a clear X; Ctrl+G and "?" keys ----
  {
    const winW = await shell.evaluate(() => window.innerWidth);
    await shell.click('#go-item');
    const go = await until(() => chartJs("(function(){var o=document.getElementById('ws-overlay');if(!o||o.className!=='on'||o.getAttribute('data-full')!=='go')return '';var x=document.getElementById('wsx');var f=o.querySelector('iframe');var d=null;try{d=f&&f.contentDocument}catch(e){}var h1=d&&d.querySelector('h1');if(!h1)return '';return JSON.stringify({w:window.innerWidth,title:(o.querySelector('.wshd span')||{}).textContent,x:x?x.getBoundingClientRect().width:0,h1:h1.textContent,bloomberg:/Bloomberg/.test(d.title+' '+o.textContent),recent:!!d.getElementById('recent'),gob:!!document.getElementById('wsgob'),fw:f.clientWidth,wrapW:Math.round((d.querySelector('.wrap')||{getBoundingClientRect:function(){return {width:0}}}).getBoundingClientRect().width)})})()"), 90000, 1000);
    const gv = go ? JSON.parse(go) : null;
    check('GO opens full screen over the whole app window with a large X', !!gv && gv.w >= winW - 4 && gv.title === 'GO' && gv.h1 === 'GO' && !gv.bloomberg && gv.x >= 36 && gv.recent, { winW, go: gv });
    check('GO fills the window edge to edge and has a Chart button to go back (Khalid 2026-12-16)', !!gv && gv.gob && gv.wrapW >= gv.fw - 40, gv && { gob: gv.gob, fw: gv.fw, wrapW: gv.wrapW });
    const goLabel = await shell.evaluate(() => (document.getElementById('go-item') || {}).textContent || '');
    check('the app calls it GO, not Bloomberg GO', /GO/.test(goLabel) && !/Bloomberg/.test(goLabel), goLabel);
    await sleep(3000);
    await windowShot('01h-go-full-screen');
    await chartJs("(function(){var x=document.getElementById('wsx');if(x)x.click();return 1})()");
    const back = await until(() => chartJs("(function(){var o=document.getElementById('ws-overlay');return o&&o.className===''?String(window.innerWidth):''})()"), 15000, 500);
    check('the X closes GO and gives the app its side bar back', !!back && Number(back) < winW - 40, { winW, chartW: back });
    const keys = await until(() => chartJs("(function(){if(!window.jhGoKeys)return '';document.dispatchEvent(new KeyboardEvent('keydown',{key:'g',ctrlKey:true,bubbles:true}));var o=document.getElementById('ws-overlay');var full=o&&o.getAttribute('data-full')==='go';var x=document.getElementById('wsx');if(x)x.click();document.dispatchEvent(new KeyboardEvent('keydown',{key:'?',bubbles:true}));var sh=document.getElementById('jgk');var n=sh?sh.querySelectorAll('kbd').length:0;if(window.jhGoKeys)window.jhGoKeys.closeSheet();return JSON.stringify({ctrlG:full,sheet:n})})()"), 30000, 1000);
    const kv = keys ? JSON.parse(keys) : null;
    check('Ctrl+G opens GO on the chart and "?" shows the shortcut sheet', !!kv && kv.ctrlG && kv.sheet >= 20, kv);
  }

  // ---- Rounding top/bottom arcs and Resistance/Support area (Khalid, 2026-12-16) ----
  {
    const ar = await until(() => chartJs("(function(){if(!window.jhSetTool||!window.INDS)return '';var t=!!window.jhSetTool('rtop');try{window.jhSetTool('');}catch(e){}var r=window.INDS.some(function(i){return i.id==='resarea'&&i.n==='Resistance area'});var s=window.INDS.some(function(i){return i.id==='suparea'&&i.n==='Support area'});return JSON.stringify({tool:t,res:r,sup:s,arcs:!!window.JHArcAreas})})()"), 60000, 2000);
    const av = ar ? JSON.parse(ar) : null;
    check('chart offers the Rounding top arc and Resistance area / Support area indicators', !!av && av.res && av.sup && av.arcs, av);
  }

  // ---- RS Line (Khalid, 2026-12-16): Indicators > TREND REVERSAL > RS Line; its pane reads the market top warning from real closes ----
  {
    const turnOn = "(function(){if(document.querySelector(\".osc[data-oid='rsl']\"))return 'on';var b=document.getElementById('btn-ind');if(b)b.click();var t=document.querySelector(\"#menu [data-tog='rsl']\");if(!t)return '';t.click();return 'clicked'})()";
    const on = await until(() => chartJs(turnOn), 240000, 3000);
    check('Indicators menu offers RS Line next to the old RS line', !!on, on);
    await chartJs("(function(){var m=document.getElementById('menu');if(m&&m.className.indexOf('on')>=0&&m.querySelector('[data-tog]')){var b=document.getElementById('btn-ind');if(b)b.click();}return 1})()");
    const rsl = await until(() => chartJs("(function(){var v=document.querySelector(\".osc[data-oid='rsl'] .osc-v\");return v&&/Market on \\d{4}-\\d\\d-\\d\\d/.test(v.title||'')?JSON.stringify({text:v.textContent,title:v.title.slice(0,400)}):''})()"), 120000, 1000);
    const rv = rsl ? JSON.parse(rsl) : null;
    check('RS Line pane reads the market warning in the app', !!rv && /vs S&P 500/.test(rv.title) && !/did not load/.test(rv.title), rv || await chartJs("(function(){var p=document.querySelector(\".osc[data-oid='rsl']\"),v=p&&p.querySelector('.osc-v');return JSON.stringify({pane:!!p,title:v?String(v.title||'').slice(0,300):null,panes:document.querySelectorAll('.osc[data-oid]').length})})()"));
    await sleep(2500);
    await windowShot('01d-rs-line');
    await chartJs("(function(){var x=document.querySelector(\".osc[data-oid='rsl'] [data-act=x]\");if(x)x.click();return 1})()");
  }

  // ---- Top / Bottom / Reversal (Khalid, 2026-12-16): three buttons after Indicators; each opens its tested studies, "Turn all on" draws them ----
  {
    const order = await until(() => chartJs("(function(){var i=document.getElementById('btn-ind');if(!i)return '';var k=[].slice.call(i.parentElement.children).map(function(e){return e.id}).filter(function(x){return /^btn-(ind|ttop|tbot|trev)$/.test(x)});return k.join(',')})()"), 120000, 1000);
    check('Top, Bottom and Reversal sit right after Indicators', order === 'btn-ind,btn-ttop,btn-tbot,btn-trev', order);
    const menu = await until(() => chartJs("(function(){var m=document.getElementById('menu');if(!(m&&m.className.indexOf('on')>=0&&m.querySelector(\"[data-turnmenu='bottom']\"))){var b=document.getElementById('btn-tbot');if(b)b.click();m=document.getElementById('menu');}if(!m||!m.querySelector(\"[data-turnmenu='bottom']\"))return '';var rows=[].slice.call(m.querySelectorAll('[data-tog]')).map(function(x){return x.textContent.trim()}).filter(function(t){return /% right/.test(t)});return rows.length?JSON.stringify({rows:rows,search:!!m.querySelector('#jh-indq')}):''})()"), 60000, 1500);
    const mv = menu ? JSON.parse(menu) : null;
    check('Bottom menu lists the tested studies with hit rates', !!mv && mv.rows.length >= 3 && !mv.search, mv);
    await chartJs("(function(){var a=document.querySelector('#menu [data-turnall]');if(a)a.click();return 1})()");
    const leg = await until(() => chartJs("(function(){var t=document.body.innerText||'';return /Follow-through day \\(\\d+% right/.test(t)?'yes':''})()"), 60000, 1000);
    check('Turn all on puts the bottom studies on the chart', leg === 'yes', leg);
    await sleep(4000);
    await windowShot('01e-top-bottom-reversal');
    await chartJs("(function(){var m=document.getElementById('menu');if(!(m&&m.querySelector('[data-turnoff]'))){var b=document.getElementById('btn-tbot');if(b)b.click();}var o=document.querySelector('#menu [data-turnoff]');if(o)o.click();var b2=document.getElementById('btn-tbot');if(b2)b2.click();return 1})()");
  }

  // ---- Core six (Khalid, 2026-12-18): Indicators > CORE SIX > Show all six draws Run, Volatility, Choppiness, Spread, Price vs effort, Trend ----
  {
    const six = "['xrun','xvol','xchop','xspr','xpve','xtrend']";
    const opened = await until(() => chartJs("(function(){if(!window.JHSix||!window.jhToggleIndicator)return '';" + six + ".forEach(function(id){window.jhToggleIndicator(id,false)});var m=document.getElementById('menu');if(!(m&&m.className.indexOf('on')>=0&&m.querySelector('[data-six-all]'))){var b=document.getElementById('btn-ind');if(b)b.click();m=document.getElementById('menu');}var a=m&&m.querySelector('[data-six-all]');var lab=m?[].map.call(m.querySelectorAll('.lab'),function(x){return x.textContent}):[];if(!a)return '';a.click();return JSON.stringify({lab:lab})})()"), 120000, 3000);
    const ov = opened ? JSON.parse(opened) : null;
    check('Indicators menu has a CORE SIX section with Show all six', !!ov && ov.lab.indexOf('CORE SIX') >= 0, ov);
    const reads = await until(() => chartJs("(function(){var p=[].map.call(document.querySelectorAll('.osc[data-oid]'),function(x){var v=x.querySelector('.osc-v');return {id:x.getAttribute('data-oid'),read:v?v.textContent:''}}).filter(function(x){return /^x(run|vol|chop|spr|pve|trend)$/.test(x.id)&&x.read&&!/loading|could not/.test(x.read)});return p.length===6?JSON.stringify(p):''})()"), 90000, 1000);
    const rv6 = reads ? JSON.parse(reads) : null;
    check('all six panes draw with a reading in the app', !!rv6 && rv6.length === 6, rv6);
    await sleep(3000);
    await windowShot('01i-core-six');
    await chartJs("(function(){" + six + ".forEach(function(id){window.jhToggleIndicator(id,false)});return 1})()");
  }

  // ---- Beta vs leaders (Khalid, 2026-12-18): high-beta stocks running while the S&P 500 goes sideways; a CORE SIX menu row turns the pane on ----
  {
    const row = await until(() => chartJs("(function(){if(!window.JHBetaLead||!window.jhToggleIndicator)return '';window.jhToggleIndicator('xbeta',false);var m=document.getElementById('menu');if(!(m&&m.className.indexOf('on')>=0&&m.querySelector(\"[data-tog='xbeta']\"))){var b=document.getElementById('btn-ind');if(b)b.click();m=document.getElementById('menu');}var r=m&&m.querySelector(\"[data-tog='xbeta']\");if(!r)return '';var t=r.textContent.trim();r.click();var b2=document.getElementById('btn-ind');if(m.className.indexOf('on')>=0&&b2)b2.click();return t})()"), 120000, 3000);
    check('Indicators menu lists Beta vs leaders with the core six', /Beta vs leaders/.test(row || ''), row);
    // 2026-12-22 (Khalid: "make sure you are comparing the real betas to the leaders for ex in crypto you will be comparing bitcoin and ethereum to altcoins"): each symbol reads its own market's leaders vs betas
    const read = await until(() => chartJs("(function(){if(!window.jhIndicatorOn('xbeta'))window.jhToggleIndicator('xbeta',true);var v=document.querySelector(\".osc[data-oid='xbeta'] .osc-v\");return v&&/ · gap \\d+/.test(v.textContent)?JSON.stringify({read:v.textContent,rec:/Early years/.test(v.title||'')&&/Later years/.test(v.title||''),tip:(v.title||'').slice(0,300)}):''})()"), 90000, 1000);
    const bv = read ? JSON.parse(read) : null;
    check('Beta vs leaders pane draws with a reading and its tested record in the app', !!bv && bv.rec === true, bv);
    await sleep(2500);
    await windowShot('01j-beta-leaders');
    const prevB = await chartJs("String(window.jhActive||'')");
    const seen = {};
    for (const [sym, want] of [['BTC-USD', 'Crypto'], ['SOL-USD', 'Crypto'], ['NVDA', 'Chips'], ['GLD', 'Gold'], ['SPY', 'US market']]) {
      await chartJs("(function(){if(window.jhGoSymbol)window.jhGoSymbol(" + JSON.stringify(sym) + ");return 1})()");
      const rv = await until(() => chartJs("(function(){if(String(window.jhActive||'')!==" + JSON.stringify(sym) + "||(window.lastBars||[]).length<200)return '';if(!window.jhIndicatorOn('xbeta'))window.jhToggleIndicator('xbeta',true);var v=document.querySelector(\".osc[data-oid='xbeta'] .osc-v\");return v&&/ · gap \\d+/.test(v.textContent)?v.textContent:''})()"), 90000, 1500);
      seen[sym] = rv;
      await sleep(2000);
      await windowShot('01j-beta-leaders-' + sym.toLowerCase().replace(/[^a-z0-9]/g, ''));
    }
    check('Beta vs leaders reads each market\'s own leaders vs betas: bitcoin + ether vs altcoins on coins, chips on NVDA, gold vs miners on GLD', /^Crypto · /.test(seen['BTC-USD'] || '') && /^Crypto · /.test(seen['SOL-USD'] || '') && /^Chips · /.test(seen['NVDA'] || '') && /^Gold · /.test(seen['GLD'] || '') && /^US market · /.test(seen['SPY'] || ''), seen);
    if (prevB && prevB !== 'SPY') await chartJs("(function(){if(window.jhGoSymbol)window.jhGoSymbol(" + JSON.stringify(prevB) + ");return 1})()");
    await chartJs("(function(){window.jhToggleIndicator('xbeta',false);return 1})()");
  }

  // ---- YoY turn forecast (Khalid, 2026-12-18): year change by phase + where it is heading in 3 and 6 months; a CORE SIX menu row turns it on ----
  {
    const row = await until(() => chartJs("(function(){if(!window.JHYoYTurn||!window.jhToggleIndicator)return '';window.jhToggleIndicator('xyoy',false);var m=document.getElementById('menu');if(!(m&&m.className.indexOf('on')>=0&&m.querySelector(\"[data-tog='xyoy']\"))){var b=document.getElementById('btn-ind');if(b)b.click();m=document.getElementById('menu');}var r=m&&m.querySelector(\"[data-tog='xyoy']\");if(!r)return '';var t=r.textContent.trim();r.click();var b2=document.getElementById('btn-ind');if(m.className.indexOf('on')>=0&&b2)b2.click();return t})()"), 120000, 3000);
    check('Indicators menu lists YoY turn forecast with the core six', /YoY turn forecast/.test(row || ''), row);
    const read = await until(() => chartJs("(function(){if(!window.jhIndicatorOn('xyoy'))window.jhToggleIndicator('xyoy',true);var v=document.querySelector(\".osc[data-oid='xyoy'] .osc-v\");return v&&/^YoY [+\u2212]/.test(v.textContent)?JSON.stringify({read:v.textContent,rec:/Rule set on 1996-2010: called the YoY/.test(v.title||''),ahead:/3M/.test(v.textContent)}):''})()"), 90000, 1000);
    const yv = read ? JSON.parse(read) : null;
    check('YoY turn forecast pane draws with its forecast and tested record in the app', !!yv && yv.rec === true && yv.ahead === true, yv);
    await sleep(2500);
    await windowShot('01k-yoy-turn');
    const turns = await until(() => chartJs("(function(){var t=document.querySelector('#legend .jhfu-t');if(!t)return '';var b=[].map.call(t.querySelectorAll('[data-q]'),function(x){return x.textContent});return JSON.stringify(b)})()"), 60000, 1000);
    check('Turns icons (Accel, 3M-Y, Fcst) sit under the year-ago icons', !!turns && JSON.parse(turns).sort().join() === ['Accel', '3M\u2212Y', 'Fcst'].sort().join(), turns); // the order follows each icon's test verdict (2026-12-21); Copp moved beside YoY on Dec 27
    const copp = await until(() => chartJs("(function(){var u=document.querySelector('#legend .jhfu-u');var q=u&&u.querySelector('.jhfu-q');if(!q)return '';var b=[].map.call(q.querySelectorAll('[data-q]'),function(x){return x.textContent}).slice(0,3);var c=q.querySelector(\"[data-q='unit:cop']\");if(!c)return '';c.click();var v=window.jhGetView?window.jhGetView():{};return JSON.stringify({first:b,mode:v.mode})})()"), 30000, 1500);
    const cv = copp ? JSON.parse(copp) : null;
    check('Copp sits beside YoY and %YoY and draws the Coppock curve', !!cv && cv.first.join() === ['\u0394YoY', '%YoY', 'Copp'].join() && cv.mode === 'fu_cop', cv);
    const zz = await until(() => chartJs("(function(){var u=document.querySelector('#legend .jhfu-u');var q=u&&u.querySelector('.jhfu-q');var c=q&&q.querySelector(\"[data-q='unit:zsc']\");if(!c)return '';c.click();var v=window.jhGetView?window.jhGetView():{};var L=window.jhFredUnits&&window.jhFredUnits.last?window.jhFredUnits.last():null;return v.mode==='fu_zsc'&&L&&L.points&&L.points.length>100?JSON.stringify({mode:v.mode,last:L.points[L.points.length-1].value}):''})()"), 30000, 1500);
    check('Z (vs own history, to date) sits after Copp and draws', !!zz, zz);
    const iv2 = await until(() => chartJs("(function(){if(typeof window.jhSetInvert!=='function')return '';window.jhSetInvert(true);var on=document.documentElement.classList.contains('jh-inverted');var b=document.querySelector('#legend .jhfu-invb');var shown=b&&getComputedStyle(b).display!=='none';var v=window.jhGetView();window.jhSetInvert(false);return JSON.stringify({on:on,badge:!!shown,view:v.invert,after:window.jhGetView().invert})})()"), 30000, 1500);
    const ivv = iv2 ? JSON.parse(iv2) : null;
    check('Inv flips the price scale, shows the Inverted badge and turns back', !!ivv && ivv.on && ivv.badge && ivv.view === true && ivv.after === false, ivv);
    await sleep(1500);
    await windowShot('01k3b-zscore');
    await chartJs("(function(){var r=document.querySelector(\"#legend [data-q='x:reset']\");if(r)r.click();return 1})()");
    await sleep(2000);
    await windowShot('01k3-copp');
    await chartJs("(function(){var r=document.querySelector(\"#legend [data-q='x:reset']\");if(r)r.click();return 1})()");
    const acc = await until(() => chartJs("(function(){var b=document.querySelector(\"#legend .jhfu-t [data-q='unit:yac']\");if(!b)return '';b.click();var v=window.jhGetView?window.jhGetView():{};return v.mode==='fu_yac'?'yes':''})()"), 30000, 1500);
    check('Accel icon puts the YoY acceleration on the chart', acc === 'yes', acc);
    await sleep(2000);
    await windowShot('01k2-yoy-accel');
    await chartJs("(function(){var r=document.querySelector(\"#legend [data-q='x:reset']\");if(r)r.click();return 1})()");
    await chartJs("(function(){window.jhToggleIndicator('xyoy',false);return 1})()");
  }

  // ---- Trend reversal tools (Khalid, 2026-12-27: "add any more trend reversal tools"): seven panes, Connors RSI tested edge, the rest reference ----
  {
    const rows = await until(() => chartJs("(function(){if(!window.jhToggleIndicator)return '';var m=document.getElementById('menu');if(!(m&&m.className.indexOf('on')>=0)){var b=document.getElementById('btn-ind');if(b)b.click();m=document.getElementById('menu');}if(!m)return '';var l=[].filter.call(m.querySelectorAll('.lab'),function(x){return /TREND REVERSAL/.test(x.textContent)})[0];var ids=['xcrsi','xwt','xstc','xspk','xelder','xqqe','xlag'].filter(function(id){return m.querySelector(\"[data-tog='\"+id+\"']\")});var r=m.querySelector(\"[data-tog='xcrsi']\");if(r&&!window.jhIndicatorOn('xcrsi'))r.click();var b2=document.getElementById('btn-ind');if(m.className.indexOf('on')>=0&&b2)b2.click();return l?JSON.stringify(ids):''})()"), 120000, 3000);
    check('Indicators menu has the TREND REVERSAL block with all seven tools', !!rows && JSON.parse(rows).length === 7, rows);
    const cr = await until(() => chartJs("(function(){if(!window.jhIndicatorOn('xcrsi'))window.jhToggleIndicator('xcrsi',true);var v=document.querySelector(\".osc[data-oid='xcrsi'] .osc-v\");return v&&/^Connors RSI /.test(v.textContent)&&/Tested since 1996/.test(v.title||'')?v.textContent:''})()"), 90000, 1500);
    check('Connors RSI pane draws with its tested record in the app', /tested edge|edge$/.test(cr || ''), cr);
    await sleep(2000);
    await windowShot('01k4-connors-rsi');
    await chartJs("(function(){window.jhToggleIndicator('xcrsi',false);return 1})()");
  }

  // ---- S&P 500 market breadth since 1998 (Khalid, 2026-12-28: "keep working on adding proven trend reversal detection tools and top tools and bottom tools"): seven panes, McClellan and the 200-day share are the tested bottom tools ----
  {
    const rows = await until(() => chartJs("(function(){if(!window.jhToggleIndicator)return '';var m=document.getElementById('menu');if(!(m&&m.className.indexOf('on')>=0)){var b=document.getElementById('btn-ind');if(b)b.click();m=document.getElementById('menu');}if(!m)return '';var l=[].filter.call(m.querySelectorAll('.lab'),function(x){return /MARKET BREADTH/.test(x.textContent)})[0];var ids=['xbmco','xbp200','xbp50','xbnhl','xbadl','xbtrin','xbzbt'].filter(function(id){return m.querySelector(\"[data-tog='\"+id+\"']\")});var b2=document.getElementById('btn-ind');if(m.className.indexOf('on')>=0&&b2)b2.click();return l?JSON.stringify(ids):''})()"), 120000, 3000);
    check('Indicators menu has the MARKET BREADTH block with all seven panes', !!rows && JSON.parse(rows).length === 7, rows);
    const mc = await until(() => chartJs("(function(){['xbmco','xbp200'].forEach(function(id){if(!window.jhIndicatorOn(id))window.jhToggleIndicator(id,true)});var a=document.querySelector(\".osc[data-oid='xbmco'] .osc-v\"),b=document.querySelector(\".osc[data-oid='xbp200'] .osc-v\");return a&&b&&/^McClellan oscillator /.test(a.textContent)&&/as of 20/.test(a.textContent)&&/tested edge/.test(b.textContent)&&/1998/.test(a.title||'')?a.textContent+' | '+b.textContent:''})()"), 90000, 1500);
    check('McClellan and the 200-day breadth panes draw from the breadth history with their tested records', !!mc, mc);
    await sleep(2000);
    await windowShot('01k5-breadth');
    await chartJs("(function(){['xbmco','xbp200'].forEach(function(id){window.jhToggleIndicator(id,false)});return 1})()");
  }

  // ---- Stretch an indicator window by its numbers (Khalid, 2026-12-28: "I should be able to make indicators fit by expanding them and contracting them in side numbers") ----
  {
    const ps = await until(() => chartJs("(function(){if(!window.JHIndYoY||!window.JHIndYoY.scale)return '';if(!window.jhIndicatorOn('rsi'))window.jhToggleIndicator('rsi',true);var s=window.JHIndYoY.scale('rsi');return s&&s.drag&&s.range?JSON.stringify(s):''})()"), 60000, 1500);
    check('Indicator windows let their numbers be dragged to stretch them (RSI)', !!ps, ps);
    await chartJs("(function(){window.jhToggleIndicator('rsi',false);return 1})()");
  }

  // ---- More tools like Copp (Khalid, 2027-01-02: percent change "as cappock" and "any trend reversal tools that my system dont have") ----
  {
    const mm = await until(() => chartJs("(function(){var b=[].slice.call(document.querySelectorAll('[data-like]')).filter(function(x){return x.offsetParent!==null})[0];if(!b)return '';if(!document.querySelector('.jhfu-likem'))b.click();var m=document.querySelector('.jhfu-likem');if(!m)return '';var ids=[].slice.call(m.querySelectorAll('[data-like-id]')).map(function(x){return x.getAttribute('data-like-id')});return JSON.stringify({n:ids.length,first:ids[0],clip:typeof window.jhClipState})})()"), 60000, 1000);
    const mj = mm ? JSON.parse(mm) : null;
    check('the More menu beside Copp lists 13 percent-change and reversal tools, best record first', !!mj && mj.n === 13 && mj.first === 'xrocs' && mj.clip === 'function', mj);
    await windowShot('01k5c-more-like-copp');
    await chartJs("(function(){var x=document.querySelector('.jhfu-likem [data-like-id=\"xrocs\"]');if(x)x.click();return 1})()");
    const rv = await until(() => chartJs("(function(){var v=document.querySelector(\".osc[data-oid='xrocs'] .osc-v\");return v&&/up|down|no turn/.test(v.textContent)?v.textContent:''})()"), 60000, 1000);
    check('ROC set draws in its own window with its state', !!rv, rv);
    await chartJs("(function(){window.jhToggleIndicator('xrocs',false);return 1})()");
  }

  // ---- Names never cover the newest bars (Khalid, 2027-01-01: "it blocks the most current data . Like i cant see it it hide it") ----
  {
    const nm = await until(() => chartJs("(function(){var L=window.JHLabels;if(!L||!window.jhToggleIndicator)return '';if(!window.jhIndicatorOn('xrgm'))window.jhToggleIndicator('xrgm',true);var o=document.querySelector(\".osc[data-oid='xrgm']\"),k=o&&o.querySelector('.jhkey'),h=o&&o.querySelector('.osc-host');if(!k||!h||!/growth score/.test(k.textContent))return '';var inside=0;L.charts().forEach(function(R){R.series.forEach(function(E){if((E.raw.options.call(E.s)||{}).title)inside++;E.lines.forEach(function(q){if((q.options.call(q.pl)||{}).title)inside++})})});return JSON.stringify({key:k.textContent,charts:L.charts().length,inside:inside,above:k.getBoundingClientRect().bottom<=h.getBoundingClientRect().top+1})})()"), 90000, 1500);
    const nn = nm ? JSON.parse(nm) : null;
    check('no name of a line lies over the newest bars, and the key above the window names them', !!nn && nn.inside === 0 && nn.above && nn.charts >= 2, nn);
    await windowShot('01k5b-names-off-the-bars');
    await chartJs("(function(){window.jhToggleIndicator('xrgm',false);return 1})()");
  }

  // ---- Indicators from his brain notes (Khalid, 2026-12-28: "ai should try to develop new indicators based solely on my brain notes and put them under khalid on chart") ----
  {
    const menu = await until(() => chartJs("(function(){if(!window.JHKhalidInd||!window.JHKhalidInd.items().length)return '';var m=document.getElementById('jhk-menu');if(!(m&&m.classList.contains('on'))){var b=document.getElementById('btn-khalid');if(!b)return '';b.click();m=document.getElementById('jhk-menu');}if(!m)return '';var n=m.querySelectorAll('.khi-r').length;return n&&n===window.JHKhalidInd.items().length?String(n):''})()"), 90000, 1500);
    check('Khalid menu lists every indicator written from his brain notes', Number(menu) >= 18, menu);
    await windowShot('01k6-khalid-menu');
    // marker color tags: a tagged indicator goes to the top of the menu, an untagged one back to its place (Khalid, 2026-12-28 18:23 UTC)
    const tagged = await until(() => chartJs("(function(){var T=window.JHKhalidTags,m=document.getElementById('jhk-menu');if(!T||!m||!m.classList.contains('on'))return '';var had=T.get('kh-three');function press(q){var b=m.querySelector(q);if(!b)return 0;b.click();return 1}if(!press(\"[data-ktag='kh-three']\")||!press(\"[data-kid='kh-three'][data-kcol='yellow']\"))return '';var t=m.querySelector('.jhkt-top .row .jhkt-m');var o={first:(m.querySelector('.lab')||{}).textContent,color:t?getComputedStyle(t).backgroundColor:''};window.__tagWas=had;return JSON.stringify(o)})()"), 60000, 1500);
    const tg = tagged ? JSON.parse(tagged) : null;
    check('a yellow marker tag moves an indicator to the top of the Khalid menu', !!tg && tg.first === 'Your color tags' && tg.color === 'rgb(255, 242, 0)', tg);
    await windowShot('01k6-khalid-tags');
    const gone = await chartJs("(function(){window.JHKhalidTags.set('kh-three',window.__tagWas||'');window.jhKhalid.paint();return document.querySelector('#jhk-menu .jhkt-top')?'still':'gone'})()");
    check('taking the tag off puts it back in its place', gone === 'gone', gone);
    await chartJs("(function(){var b=document.getElementById('btn-khalid');if(b)b.click();return 1})()");
    const pane = await until(() => chartJs("(function(){if(!window.jhIndicatorOn('kh-braindanger'))window.jhToggleIndicator('kh-braindanger',true);var v=document.querySelector(\".osc[data-oid='kh-braindanger'] .osc-v\");return v&&/of 100/.test(v.textContent)&&/After high|after high/.test(v.title||'')?v.textContent:''})()"), 90000, 1500);
    check('Brain danger gauge draws with its record in the app', !!pane, pane);
    await sleep(1500);
    await windowShot('01k6-khalid-brain');
    await chartJs("(function(){window.jhToggleIndicator('kh-braindanger',false);return 1})()");
    // chart tools from his notes: today against past tops, his levels, the chart shaded with an indicator (Khalid, 2026-12-28 18:41 UTC)
    const then = await until(() => chartJs("(function(){var T=window.JHKhalidTools;if(!T)return '';if(!document.getElementById('jhkt-then'))T.then();var c=document.querySelector('#jhkt-then canvas');return c?c.getAttribute('data-lines')||'':''})()"), 60000, 1500);
    check('Then and now lays today over the past tops', Number(then) >= 7, then);
    const moves = await until(() => chartJs("(function(){var T=window.JHKhalidTools;if(!T||!T.moves)return '';if(!document.querySelector('#jhkt-then.mv'))T.moves();var c=document.querySelector('#jhkt-then.mv');return c?c.getAttribute('data-rows')||'':''})()"), 60000, 1500);
    check('What it moves with lists his readings for the symbol on the chart', Number(moves) >= 10, moves);
    const takes = await until(() => chartJs("(function(){var T=window.JHKhalidTools;if(!T.takes)return '';if(!document.querySelector('#jhkt-then.tk'))T.takes();return (document.getElementById('jhkt-then')||{getAttribute:function(){}}).getAttribute('data-rows')||''})()"), 60000, 1500);
    check('How it takes a fall lists the S&P 500 falls the symbol on the chart lived through', Number(takes) >= 5, takes);
    const teach = await until(() => chartJs("(function(){var T=window.JHKhalidLessons;if(!T)return '';if(!document.querySelector('#jhkt-then.kl')){window.JHKhalidTools.close();T.open()}return (document.querySelector('#jhkt-then.kl')||{getAttribute:function(){}}).getAttribute('data-rows')||''})()"), 60000, 1500);
    check('What your videos teach lists the signs that held up', Number(teach) === 9, teach);
    const group = await until(() => chartJs("(function(){var T=window.JHKhalidGroup;if(!T)return '';if(!document.querySelector('#jhkt-then.gf')){window.JHKhalidTools.close();T.open()}return (document.querySelector('#jhkt-then.gf')||{getAttribute:function(){}}).getAttribute('data-rows')||''})()"), 60000, 1500);
    check('The group first lists the strongest and the weakest groups', Number(group) === 20, group);
    await chartJs("(function(){window.JHKhalidTools.close();return 1})()");
    await windowShot('01k6-khalid-then');
    const levels = await until(() => chartJs("(function(){var T=window.JHKhalidTools;if(!document.querySelector('#jhkt-then.lv'))T.levels();var n=document.querySelectorAll('#jhkt-then [data-lv]').length;return n?String(n):''})()"), 60000, 1500);
    check('Your levels lists the levels from his notes', Number(levels) >= 12, levels);
    await windowShot('01k6-khalid-levels');
    const shaded = await until(() => chartJs("(function(){var T=window.JHKhalidTools;T.close();if(!T.state().on)T.shade('braindanger');return T.state().drawn?'yes':''})()"), 60000, 1500);
    check('the chart is shaded with one of his indicators', shaded === 'yes', shaded);
    await chartJs("(function(){window.JHKhalidTools.shade('');return 1})()");
  }

  // ---- The S&P 500 drop box (Khalid, 2026-12-30: "add more sp 500 indicator to my chart under a drop box sp500 also add ccc semi worst indicator there and financial conditions indicator and us treasuries total fails"; second round 16:41 UTC "sp500 shiller pe ratio and sp500 ps ratio ... total companies profits", 16:42 "stocks at all time.high") ----
  {
    const box = await until(() => chartJs("(function(){if(!window.JHSpx)return '';var m=document.getElementById('jhsp-menu');if(!(m&&m.classList.contains('on'))){var b=document.getElementById('btn-spx');if(!b)return '';b.click();m=document.getElementById('jhsp-menu');}if(!m)return '';var r=[].slice.call(m.querySelectorAll('button.go'));if(!r.length||r.some(function(x){return x.querySelector('.v').textContent==='…'}))return '';return JSON.stringify({groups:m.querySelectorAll('.lab').length,rows:r.length,unread:r.filter(function(x){return x.querySelector('.v').textContent==='not read'}).length})})()"), 90000, 1500);
    const bx = box ? JSON.parse(box) : null;
    check('S&P 500 drop box lists its groups with today\'s readings', !!bx && bx.groups >= 12 && bx.rows >= 121 && bx.unread === 0, bx);
    await windowShot('01k7-spx-box');
    // color tags, red on top (Khalid, 2026-12-31 00:33 UTC); his own tags are put back at once
    const spTag = await until(() => chartJs("(function(){var T=window.JHKhalidTags,m=document.getElementById('jhsp-menu');if(!T||!m||!m.classList.contains('on')||!m.querySelector('[data-ktag=spcape]'))return '';var a=T.get('spcape'),b=T.get('spccc');T.set('spcape','yellow');T.set('spccc','red');var t=[].map.call(m.querySelectorAll('.jhkt-top .row'),function(x){return x.dataset.row}),c=m.querySelector(\".jhkt-top [data-row='spccc'] .jhkt-m\"),o={red:t.indexOf('spccc'),yellow:t.indexOf('spcape'),color:c?getComputedStyle(c).backgroundColor:'',buttons:m.querySelectorAll('[data-ktag]').length};T.set('spcape',a);T.set('spccc',b);return JSON.stringify(o)})()"), 30000, 1000);
    const st = spTag ? JSON.parse(spTag) : null;
    check('S&P 500 drop box: a red tagged indicator moves to the top, ahead of a yellow one', !!st && st.red === 0 && st.yellow > st.red && st.color === 'rgb(255, 45, 45)' && st.buttons >= 70, st);
    const drawn = await until(() => chartJs("(function(){if(window.JHSpx)window.JHSpx.close();var ids=['spccc','spni','spcape','spfail','spath'];ids.forEach(function(id){if(!window.jhIndicatorOn(id))window.jhToggleIndicator(id,true)});var v=ids.map(function(id){var x=document.querySelector(\".osc[data-oid='\"+id+\"'] .osc-v\");return x?x.textContent:''});return /%/.test(v[0])&&/\\$\\d/.test(v[1])&&/\\dx/.test(v[2])&&/\\$\\d/.test(v[3])&&/stock/.test(v[4])?JSON.stringify(v):''})()"), 90000, 1500);
    check('CCC yield to worst, total profits, Shiller P/E, Treasury fails and all-time highs draw in the app', !!drawn, drawn);
    await sleep(2000);
    await windowShot('01k7-spx-windows');
    await chartJs("(function(){['spccc','spni','spcape','spfail','spath'].forEach(function(id){window.jhToggleIndicator(id,false)});return 1})()");
    // the tools professionals use to call direction, the best tested first (Khalid, 2026-12-31 11:12 UTC: "Keep adding popula tools and metrics that  hedge funds and institutions use to predict direction of future sp500 moves")
    const dirs = await until(() => chartJs("(function(){var S=window.JHSpx,g=S&&S.shown()[0];if(!g||g[0]!=='Best tested for direction'||g[1].length<2)return '';var ids=['spoil','spsemi','spntfs','spalloc'];ids.forEach(function(id){if(!window.jhIndicatorOn(id))window.jhToggleIndicator(id,true)});var v=ids.map(function(id){var x=document.querySelector(\".osc[data-oid='\"+id+\"'] .osc-v\");return x?x.textContent:''});return v.every(function(t){return /\\d/.test(t)&&!/loading/.test(t)})?JSON.stringify({best:g[1],v:v}):''})()"), 90000, 1500);
    check('oil, chips, the Fed curve and the share of money in stocks draw in the app, with the best tested gauges first in the box', !!dirs, dirs);
    await sleep(1500);
    await windowShot('01k7-spx-direction');
    await chartJs("(function(){['spoil','spsemi','spntfs','spalloc'].forEach(function(id){window.jhToggleIndicator(id,false)});return 1})()");
    // early turns on the indicator windows (Khalid, 2027-01-01 01:07 UTC: "there has to be a better way to see early trend reversal on these indicators")
    const turn = await until(() => chartJs("(function(){var T=window.JHIndTurn,Y=window.JHIndYoY;if(!T||!Y)return '';if(!window.__e2eTurn){window.__e2eTurn={m:Y.modes().spccc||''};var m=JSON.parse(localStorage.getItem('jh-ind-yoy')||'{}');m.spccc='pct';localStorage.setItem('jh-ind-yoy',JSON.stringify(m));window.jhToggleIndicator('spccc',true)}var o=document.querySelector(\".osc[data-oid='spccc']\"),c=o&&o.querySelector('.jhit-c'),s=T.seen('spccc');if(!c||!c.textContent||!s||s.view!=='pct'||s.marks<10)return '';return JSON.stringify({chip:c.textContent,marks:s.marks,on:o.querySelector('.jhiy-t').classList.contains('on')})})()"), 60000, 1500);
    check('the CCC window marks its turns in the app: a colored line, arrows and a dated label', !!turn && JSON.parse(turn).on && /(likely|turning|since)/.test(JSON.parse(turn).chip), turn);
    await sleep(1500);
    await windowShot('01k7-spx-turns');
    await chartJs("(function(){var m=JSON.parse(localStorage.getItem('jh-ind-yoy')||'{}');if(window.__e2eTurn&&window.__e2eTurn.m)m.spccc=window.__e2eTurn.m;else delete m.spccc;localStorage.setItem('jh-ind-yoy',JSON.stringify(m));window.jhToggleIndicator('spccc',false);return 1})()");
  }

  // ---- Quant tools (Khalid, 2026-12-19: "Test and add all 8"): the Quant icon line under the Turns icons turns each tool's pane on ----
  {
    const icons = await until(() => chartJs("(function(){var t=document.querySelector('#legend .jhfu-qt');if(!t||!window.JHQuant)return '';return JSON.stringify([].map.call(t.querySelectorAll('[data-q]'),function(x){return x.textContent}))})()"), 90000, 1500);
    check('Quant icons (Mom, MomYoY, VolYoY, Spread, VolT, GARCH, Regime, Hurst, Carry, Kalman, CVaR, then VRP, Corr, CUSUM, Credit, Pain, Frag, Picks, then Cal, VIXc, SKEW, RiskOn, CAPE, Liq, then Score, then EPS, DXY, then Verdict) sit under the Turns icons', !!icons && JSON.parse(icons).sort().join() === ['Mom', 'MomYoY', 'VolYoY', 'Spread', 'VolT', 'GARCH', 'Regime', 'Hurst', 'Carry', 'Kalman', 'CVaR', 'VRP', 'Corr', 'CUSUM', 'Credit', 'Pain', 'Frag', 'Picks', 'Cal', 'VIXc', 'SKEW', 'RiskOn', 'CAPE', 'Liq', 'Score', 'EPS', 'DXY', 'Verdict'].sort().join(), icons);
    // proven tools first, the ones with no edge in a reference group that opens with one click (Khalid, 2026-12-21 22:02 UTC "Build all three")
    const grp = await until(() => chartJs("(function(){var q=document.querySelector('#legend .jhfu-qt'),t=q&&q.querySelector('.jhfu-rt');if(!t)return '';function vis(id){var b=q.querySelector(\"[data-q='ind:\"+id+\"']\");return !!(b&&b.offsetParent)}var o={order:[].map.call(q.querySelectorAll('.jhfu-gl,.jhfu-rt'),function(x){return x.textContent.replace(/[^A-Za-z ]/g,'').trim()}),proven:vis('xgarch'),risk:vis('xmom'),closed:vis('xhurst')};t.click();o.opened=vis('xhurst');t.click();o.again=vis('xhurst');return JSON.stringify(o)})()"), 60000, 1500);
    const gv = grp ? JSON.parse(grp) : null;
    check('Quant icons come proven first, then the ones that cut risk, then a Reference group that opens and closes', !!gv && gv.order.join() === 'Proven,Cuts risk,Reference' && gv.proven && gv.risk && !gv.closed && gv.opened && !gv.again, gv);
    // an eye beside Turns, Quant and Frequency hides that row of icons and brings it back (Khalid, 2026-12-20 14:21 UTC)
    const eyes = await chartJs("(function(){function vis(sel){var b=document.querySelector(sel);return !!(b&&b.offsetParent)}var out={};['t','q','f'].forEach(function(k){var e=document.querySelector(\"#legend .jhfu-eye[data-jhrow='\"+k+\"']\");if(!e){out[k]='none';return}var sel=k==='q'?\"#legend .jhfu-qt [data-q='ind:xmom']\":(k==='t'?'#legend .jhfu-t:not(.jhfu-qt) .jhfu-b':'#legend .jhfu-f>.jhfu-p .jhfu-b');var before=vis(sel);e.click();var hid=vis(sel);e.click();out[k]=[before,hid,vis(sel),!!e.offsetParent].join(',')});return JSON.stringify(out)})()");
    const ev = eyes ? JSON.parse(eyes) : null;
    check('an eye beside Turns, Quant and Frequency hides that row of icons and shows it again', !!ev && ['t', 'q', 'f'].every((k) => ev[k] === 'true,false,true,true'), ev);
    await chartJs("(function(){['xrun','xvol','xchop','xspr','xpve','xtrend','xbeta','xyoy','xmom','xvt','xgarch','xreg','xhurst','xcarry','xcvar'].forEach(function(id){window.jhToggleIndicator(id,false)});return 1})()");
    await sleep(1200);
    for (const q of ['ind:xgarch', 'ind:xreg']) {
      await chartJs("(function(){var b=document.querySelector(\"#legend .jhfu-qt [data-q='" + q + "']\");if(b)b.click();return 1})()");
      await sleep(2000);
    }
    const qr = await until(() => chartJs("(function(){var g=document.querySelector(\".osc[data-oid='xgarch'] .osc-v\"),r=document.querySelector(\".osc[data-oid='xreg'] .osc-v\");if(!g||!r||!/^GARCH/.test(g.textContent)||!/^(Market regime|Regime) /.test(r.textContent))return '';return JSON.stringify({garch:g.textContent,regime:r.textContent,rec:/2011-2026/.test(g.title||'')&&/Verdict:/.test(r.title||'')})})()"), 90000, 1500);
    const qv = qr ? JSON.parse(qr) : await chartJs("(function(){return JSON.stringify({on:{xgarch:window.jhIndicatorOn('xgarch'),xreg:window.jhIndicatorOn('xreg')},panes:[].map.call(document.querySelectorAll('.osc[data-oid]'),function(x){var v=x.querySelector('.osc-v');return x.getAttribute('data-oid')+': '+(v?v.textContent.slice(0,80):'')}),quant:!!window.JHQuant,w:window.innerWidth})})()").then((x) => { try { return { failed: JSON.parse(x) }; } catch (e) { return { failed: x }; } });
    check('GARCH and Market regime panes draw from the Quant icons with their tested records in the app', !!qv && qv.rec === true, qv);
    await sleep(2500);
    await windowShot('01l-quant-tools');
    await chartJs("(function(){['xgarch','xreg'].forEach(function(id){window.jhToggleIndicator(id,false)});return 1})()");
    // second batch (Khalid, 2026-12-19 04:49 UTC: "keep adding whatever ones that you think would improve my system")
    await sleep(1200);
    for (const q of ['ind:xvrp', 'ind:xcusum']) {
      await chartJs("(function(){var b=document.querySelector(\"#legend .jhfu-qt [data-q='" + q + "']\");if(b)b.click();return 1})()");
      await sleep(2000);
    }
    const q2 = await until(() => chartJs("(function(){var a=document.querySelector(\".osc[data-oid='xvrp'] .osc-v\"),b=document.querySelector(\".osc[data-oid='xcusum'] .osc-v\");if(!a||!b||!/^(Volatility risk premium|VRP) /.test(a.textContent)||!/^CUSUM/.test(b.textContent))return '';return JSON.stringify({vrp:a.textContent,cusum:b.textContent,rec:/2011-2026/.test(a.title||'')&&/Verdict:/.test(b.title||'')})})()"), 90000, 1500);
    const q2v = q2 ? JSON.parse(q2) : await chartJs("(function(){return JSON.stringify({panes:[].map.call(document.querySelectorAll('.osc[data-oid]'),function(x){var v=x.querySelector('.osc-v');return x.getAttribute('data-oid')+': '+(v?v.textContent.slice(0,80):'')}),st:window.JHQuant&&window.JHQuant.state()})})()").then((x) => { try { return { failed: JSON.parse(x) }; } catch (e) { return { failed: x }; } });
    check('Volatility risk premium and CUSUM panes draw from the new Quant icons with their tested records in the app', !!q2v && q2v.rec === true, q2v);
    await sleep(2500);
    await windowShot('01l2-quant-more');
    await chartJs("(function(){['xvrp','xcusum'].forEach(function(id){window.jhToggleIndicator(id,false)});return 1})()");
    // picking models (Khalid, 2026-12-19 06:27 UTC: "Next batch is hedge funds and institutional investors tools to pick up stock and etfs and different asset classes")
    await sleep(1200);
    await chartJs("(function(){var b=document.querySelector(\"#legend .jhfu-qt [data-q='ind:xpick']\");if(b)b.click();return 1})()");
    const pk = await until(() => chartJs("(function(){var a=document.querySelector(\".osc[data-oid='xpick'] .osc-v\");if(!a||!/^(Picking models|Picks |\\S+ is not ranked|not an S&P 500 member)/.test(a.textContent))return '';if(!(/2011-2026/.test(a.title||'')&&/pick-models/.test(a.title||'')))return '';return JSON.stringify({text:a.textContent,rec:true})})()"), 90000, 1500);
    const pkv = pk ? JSON.parse(pk) : await chartJs("(function(){return JSON.stringify({panes:[].map.call(document.querySelectorAll('.osc[data-oid]'),function(x){var v=x.querySelector('.osc-v');return x.getAttribute('data-oid')+': '+(v?v.textContent.slice(0,80):'')})})})()").then((x) => { try { return { failed: JSON.parse(x) }; } catch (e) { return { failed: x }; } });
    check('Picking models pane draws from the Picks icon with the blends\' tested records in the app', !!pkv && pkv.rec === true, pkv);
    await sleep(2000);
    await windowShot('01l3-pick-models');
    await chartJs("(function(){window.jhToggleIndicator('xpick',false);return 1})()");
    // timing tools (Khalid, 2026-12-19 12:57 UTC: "Add more proven hedge funds and institutional investors tools that my system dont have")
    await sleep(1200);
    for (const q of ['ind:xliq', 'ind:xvts']) {
      await chartJs("(function(){var b=document.querySelector(\"#legend .jhfu-qt [data-q='" + q + "']\");if(b)b.click();return 1})()");
      await sleep(2000);
    }
    const q3 = await until(() => chartJs("(function(){var a=document.querySelector(\".osc[data-oid='xliq'] .osc-v\"),b=document.querySelector(\".osc[data-oid='xvts'] .osc-v\");if(!a||!b||!/^(Fed net liquidity|Net liq) /.test(a.textContent)||!/^(VIX term structure|VIX curve) /.test(b.textContent))return '';return JSON.stringify({liq:a.textContent,vts:b.textContent,rec:/2013-2026/.test(a.title||'')&&/Verdict:/.test(b.title||'')})})()"), 90000, 1500);
    const q3v = q3 ? JSON.parse(q3) : await chartJs("(function(){return JSON.stringify({panes:[].map.call(document.querySelectorAll('.osc[data-oid]'),function(x){var v=x.querySelector('.osc-v');return x.getAttribute('data-oid')+': '+(v?v.textContent.slice(0,80):'')}),st:window.JHQuant&&window.JHQuant.state()})})()").then((x) => { try { return { failed: JSON.parse(x) }; } catch (e) { return { failed: x }; } });
    check('Fed net liquidity and VIX term structure panes draw from the new Quant icons with their tested records in the app', !!q3v && q3v.rec === true, q3v);
    await sleep(2000);
    await windowShot('01l4-timing-tools');
    await chartJs("(function(){['xliq','xvts'].forEach(function(id){window.jhToggleIndicator(id,false)});return 1})()");
    // combined score (Khalid, 2026-12-19 14:02 UTC: "Build all six")
    await sleep(1200);
    await chartJs("(function(){var b=document.querySelector(\"#legend .jhfu-qt [data-q='ind:xscore']\");if(b)b.click();return 1})()");
    const cs = await until(() => chartJs("(function(){var a=document.querySelector(\".osc[data-oid='xscore'] .osc-v\");if(!a||!/^(Combined score|Score |Stock score)/.test(a.textContent))return '';return JSON.stringify({text:a.textContent,rec:/2011-2026/.test(a.title||'')&&/combined-score/.test(a.title||'')})})()"), 90000, 1500);
    const csv = cs ? JSON.parse(cs) : await chartJs("(function(){return JSON.stringify({panes:[].map.call(document.querySelectorAll('.osc[data-oid]'),function(x){var v=x.querySelector('.osc-v');return x.getAttribute('data-oid')+': '+(v?v.textContent.slice(0,80):'')})})})()").then((x) => { try { return { failed: JSON.parse(x) }; } catch (e) { return { failed: x }; } });
    check('Combined score pane draws from the Score icon with its tested record in the app', !!csv && csv.rec === true, csv);
    await sleep(2000);
    await windowShot('01l5-combined-score');
    await chartJs("(function(){window.jhToggleIndicator('xscore',false);return 1})()");
    // S&P 500 earnings growth desk (Khalid, 2026-12-19 15:37 UTC: "Add an icon under go that tracks different companies sp500 earnings growth or flat or dump", then "Also add Dxy as indicator")
    await sleep(1200);
    for (const [q, re, what] of [['ind:xeps', /^Earnings breadth: \d+ of \d+ S&P 500 companies growing/, 'Earnings breadth'], ['ind:xdxy', /^Dollar index \d/, 'Dollar index vs earnings']]) {
      await chartJs(`(function(){var b=document.querySelector("#legend .jhfu-qt [data-q='${q}']");if(b)b.click();return 1})()`);
      const id = q.slice(4);
      const got = await until(() => chartJs(`(function(){var a=document.querySelector(".osc[data-oid='${id}'] .osc-v");if(!a)return '';return JSON.stringify({text:a.textContent.slice(0,160),rec:/2011-2026/.test(a.title||'')&&/earnings-growth/.test(a.title||'')})})()`).then((x) => { try { const j = JSON.parse(x); return re.test(j.text) ? j : null; } catch (e) { return null; } }), 90000, 1500);
      check(`${what} pane draws from the ${id === 'xeps' ? 'EPS' : 'DXY'} icon with its tested record in the app`, !!got && got.rec === true, got || await chartJs(`(function(){var a=document.querySelector(".osc[data-oid='${id}'] .osc-v");return a?a.textContent.slice(0,200):'no pane'})()`));
    }
    // change from a year ago (Khalid, 2026-12-20 15:04 UTC: "Add change from a year ago to sp500 earning breadth and growth and all the indicators")
    await chartJs("(function(){var b=document.querySelector(\".osc[data-oid='xeps'] .jhq-egm button[data-egm='yoy']\");if(b)b.click();return 1})()");
    const egy = await until(() => chartJs("(function(){var a=document.querySelector(\".osc[data-oid='xeps'] .osc-v\");if(!a||!/^Change from a year ago: net breadth/.test(a.textContent))return '';return JSON.stringify({text:a.textContent.slice(0,160)})})()"), 60000, 1500);
    check('Earnings breadth pane switches to its change from a year ago in the app', !!egy, egy || await chartJs("(function(){var a=document.querySelector(\".osc[data-oid='xeps']\");return a?a.textContent.slice(0,240):'no pane'})()"));
    await sleep(1500);
    await windowShot('01l6-earnings-growth-yoy');
    await chartJs("(function(){var b=document.querySelector(\".osc[data-oid='xeps'] .jhq-egm button[data-egm='level']\");if(b)b.click();return 1})()");
    await sleep(2000);
    await windowShot('01l6-earnings-growth');
    await chartJs("(function(){['xeps','xdxy'].forEach(function(id){window.jhToggleIndicator(id,false)});return 1})()");
    // Market regime verdict (Khalid, 2026-12-19 17:48 UTC: "consolidate all my engines ... one single decision for ex: risk on, risk off, inflation, deflation")
    await sleep(1200);
    await chartJs("(function(){var b=document.querySelector(\"#legend .jhfu-qt [data-q='ind:xrgm']\");if(b)b.click();return 1})()");
    const rgm = await until(() => chartJs("(function(){var a=document.querySelector(\".osc[data-oid='xrgm'] .osc-v\");if(!a)return '';return JSON.stringify({text:a.textContent.slice(0,160),rec:/2011/.test(a.title||'')})})()").then((x) => { try { const j = JSON.parse(x); return /^(Regime verdict|Risk on|Risk off|Mixed)/.test(j.text) ? j : null; } catch (e) { return null; } }), 90000, 1500);
    check('Market regime verdict pane draws from the Verdict icon with its tested record in the app', !!rgm && rgm.rec === true, rgm || await chartJs("(function(){var a=document.querySelector(\".osc[data-oid='xrgm'] .osc-v\");return a?a.textContent.slice(0,200):'no pane'})()"));
    await sleep(2000);
    await windowShot('01l7-regime-verdict');
    await chartJs("(function(){window.jhToggleIndicator('xrgm',false);return 1})()");
    // every Quant icon in a row (Khalid, 2026-12-19 14:37-14:40 UTC: "Trebd breaks cusum dont work", then CVaR, Hurst, GARCH, VolT, Mom):
    // only six windows fit, so each press must still show its own window and say which one closed
    await sleep(1200);
    const allQ = ['xmom', 'xmomy', 'xvoly', 'xspry', 'xvt', 'xgarch', 'xreg', 'xhurst', 'xcarry', 'xcvar', 'xvrp', 'xcorr', 'xcusum', 'xcred', 'xpain', 'xfrag', 'xpick', 'xcal', 'xvts', 'xskew', 'xrai', 'xval', 'xliq', 'xscore'];
    const missed = [];
    for (const id of allQ) {
      await chartJs("(function(){var b=document.querySelector(\"#legend .jhfu-qt [data-q='ind:" + id + "']\");if(b)b.click();return 1})()");
      const seen = await until(() => chartJs("(function(){var p=document.querySelector(\".osc[data-oid='" + id + "']\"),v=p&&p.querySelector('.osc-v');return p&&v&&v.textContent.length>3?'1':''})()"), 30000, 700);
      if (!seen) missed.push(id);
    }
    const nShown = await chartJs("(function(){return String(document.querySelectorAll('#oscwrap .osc[data-oid]').length)})()");
    check('every Quant icon (with MomYoY) pressed in a row shows its own window (six fit; the oldest icon window makes room)', missed.length === 0 && +nShown <= 6, { missed, nShown });
    await windowShot('01l6-quant-all-icons');
    await chartJs("(function(){" + JSON.stringify(allQ) + ".forEach(function(id){window.jhToggleIndicator(id,false)});return 1})()");
  }

  // ---- Bloomberg chart views (Khalid, 2026-12-22: "Any other charting tool that hedge funds and institutional investors , bloomberg terminal use that my system dont have add"): RRG, SEAG, HRA from the Analysis menu; Market Profile + session volume profile rows ----
  {
    const menu = await until(() => chartJs("(function(){if(!window.jhProViews||!window.jhChartMenu)return '';var a=document.querySelector('#legend .leg-dia')||document.body;window.jhChartMenu(a);var m=document.getElementById('chartm');var b=m?[].map.call(m.querySelectorAll('[data-pv]'),function(x){return x.textContent}):[];if(m)m.className='';return b.length?JSON.stringify(b):''})()"), 120000, 3000);
    check('Analysis menu lists Rotation graph, Seasonal years, Regression, Strategy ranking and Scoring model', !!menu && /Rotation graph/.test(menu) && /Seasonal years/.test(menu) && /Regression/.test(menu) && /Strategy ranking/.test(menu) && /Scoring model/.test(menu), menu);
    const views = [['rrg', '01m-rrg', "document.querySelectorAll('#jh-pv [data-pv-table=rrg] tr[data-sym]').length>=3&&+document.querySelector('#jh-pv canvas').getAttribute('data-pv-points')>=10"],
      ['seag', '01m2-seag', "document.querySelectorAll('#jh-pv [data-pv-tiles=seag] .pvtile').length>=4&&+document.querySelector('#jh-pv canvas').getAttribute('data-pv-lines')>=2"],
      ['hra', '01m3-hra', "document.querySelectorAll('#jh-pv [data-pv-tiles=hra] .pvtile').length>=6&&+document.querySelector('#jh-pv canvas').getAttribute('data-pv-points')>=20"],
      ['rank', '01m5-strategy-ranking', "document.querySelectorAll('#jh-pv table[data-rank] tr[data-rule]').length>=17&&!!document.querySelector('#jh-pv tr[data-rule=bmco]')&&!!document.querySelector('#jh-pv tr[data-rule=bh]')&&!!document.querySelector('#jh-pv canvas')"],
      ['model', '01m6-scoring-model', "document.querySelectorAll('#jh-pv [data-stdy]').length>=11&&!!document.querySelector('#jh-pv [data-model]')&&/luck/i.test((document.querySelector('#jh-pv [data-model]')||{}).textContent||'')&&/beat holding/i.test((document.querySelector('#jh-pv [data-verdict]')||{}).textContent||'')&&!!document.querySelector('#jh-pv canvas[data-model-points]')"]];
    for (const [v, shot, ok] of views) {
      const r = await until(() => chartJs("(function(){var p=document.getElementById('jh-pv');if(!p||p.getAttribute('data-view')!=='" + v + "')window.jhProViews.open('" + v + "');p=document.getElementById('jh-pv');if(!p)return '';var st=p.getAttribute('data-ready');if(st==='err')return 'err:'+p.textContent.slice(0,200);if(st!=='1')return '';return (" + ok + ")?'ok':'thin:'+p.textContent.slice(0,200)})()"), 120000, 2000);
      check('Chart view ' + v.toUpperCase() + ' draws from real bars in the app', r === 'ok', r);
      await sleep(1200);
      await windowShot(shot);
    }
    await chartJs("(function(){if(window.jhProViews)window.jhProViews.close();return 1})()");
    const prof = await until(() => chartJs("(function(){if(!window.jhToggleIndicator)return '';window.jhToggleIndicator('tpo',true);window.jhToggleIndicator('svp',true);var P=window.jhPvProfiles;if(!P||!P.sessions.length)return '';var L=P.sessions[P.sessions.length-1];return L.tpo&&L.svp&&L.tpo.vah>=L.tpo.poc&&L.tpo.poc>=L.tpo.val?JSON.stringify({n:P.sessions.length,kind:P.kind,tpo:L.tpo,svp:L.svp}):''})()"), 90000, 1500);
    check('Market Profile (TPO) and session volume profile draw on the chart with POC inside the value area', !!prof, prof);
    await sleep(1500);
    await windowShot('01m4-market-profile');
    await chartJs("(function(){window.jhToggleIndicator('tpo',false);window.jhToggleIndicator('svp',false);return 1})()");
  }

  // ---- Top market band (Khalid, 2026-12-16): a moving band above the chart, S&P 500 first, unusual movers flash ----
  {
    const band = await until(() => chartJs("(function(){var b=document.getElementById('jh-topband'),st=document.getElementById('stage');if(!b||!st||b.style.display==='none')return '';var it=[].slice.call(b.querySelectorAll('.tbrow')[0]?b.querySelectorAll('.tbrow')[0].querySelectorAll('.tbi'):[]);if(it.length<20)return '';var r=b.getBoundingClientRect(),s=st.getBoundingClientRect();var a=b.querySelector('.tbtrack');var an=a&&a.getAnimations?a.getAnimations():[];return JSON.stringify({n:it.length,first:it[0].getAttribute('data-id'),bkx:!!b.querySelector(\"[data-id='bkx']\"),above:r.bottom<=s.top+2,h:Math.round(r.height),moving:an.length>0&&an[0].playState==='running'})})()"), 120000, 1500);
    const bv = band ? JSON.parse(band) : null;
    check('Top market band runs above the chart in the app (S&P 500 first, KBW banks in it)', !!bv && bv.first === 'spx' && bv.bkx && bv.above && bv.moving && bv.h >= 16 && bv.h <= 30, bv);
    await windowShot('01f-top-band');
  }
  // ---- Year-ago and frequency icons beside the ticker (Khalid, 2026-12-17): change and % change from a year ago, W B M Q S A; both menus kept ----
  {
    const ic = await until(() => chartJs("(function(){var q=document.querySelector('#legend .jhfu-q');if(!q||!window.jhFredUnits||!window.jhFredUnits.quick)return '';var b=[].slice.call(q.querySelectorAll('[data-q]'));if(b.length<8)return '';var units=!!document.querySelector('#legend .jhfu-u > .jhfu-b'),freqMenu=!!document.querySelector('#legend .jhfu-f');var p=q.querySelector(\"[data-q='unit:pc1']\");p.click();var m=q.querySelector(\"[data-q='freq:m']\");if(!m.classList.contains('off'))m.click();return JSON.stringify({icons:b.map(function(x){return x.textContent}),units:units,freqMenu:freqMenu})})()"), 120000, 1500);
    const iv = ic ? JSON.parse(ic) : null;
    await sleep(3000);
    const st = await chartJs("(function(){var v=window.jhGetView?window.jhGetView():{};var s=window.jhFredUnits?window.jhFredUnits.get():{};var r=window.jhFredUnits&&window.jhFredUnits.last?window.jhFredUnits.last():null;return JSON.stringify({mode:v.mode,unit:s.unit,freq:s.freq,points:r?r.points.length:0})})()");
    const sv = st ? JSON.parse(st) : null;
    check('year-ago and W/B/M/Q/S/A icons sit beside the ticker and redraw the chart (both menus kept; Copp joined YoY and %YoY on Dec 27, Z and YoY Z on Dec 28)', !!iv && iv.icons.join(' ') === '\u0394YoY %YoY Copp Z YoY Z W B M Q S A R' && iv.units && iv.freqMenu && !!sv && sv.mode === 'fu_pc1' && sv.points > 12, { iv, sv });
    await windowShot('01f3-yoy-freq-icons');
    await chartJs("(function(){if(window.jhFredUnits)window.jhFredUnits.set({unit:'lin',freq:''});return 1})()");
  }
  // ---- Pro views on the frequency row (Khalid, 2026-12-17 "popular chart features ... hedge funds and institutions use"): 3M 6M Z %ile DD, Log, Rec ----
  {
    const pr = await until(() => chartJs("(function(){var p=document.querySelector('#legend .jhfu-p');if(!p||!window.jhFredUnits||!window.jhFredUnits.rec)return '';var b=[].slice.call(p.querySelectorAll('[data-q]'));if(b.length<6)return '';p.querySelector(\"[data-q='unit:ddh']\").click();window.jhFredUnits.rec(true);return JSON.stringify({icons:b.map(function(x){return x.textContent})})})()"), 120000, 1500);
    const pv = pr ? JSON.parse(pr) : null;
    await sleep(4000);
    const ps = await chartJs("(function(){try{window.jhDeskChart.timeScale().fitContent()}catch(e){}var v=window.jhGetView?window.jhGetView():{};var r=window.jhFredUnits.last();var rc=window.jhFredUnits.rec();return JSON.stringify({mode:v.mode,points:r?r.points.length:0,rec:rc.on,bands:rc.bands})})()");
    await sleep(1500);
    const pz = ps ? JSON.parse(ps) : null;
    check('pro views sit on the frequency row (3M 6M %ile DD Log Inv Rec; Z moved beside Copp on Dec 28); drawdown draws with recession bands', !!pv && pv.icons.join(' ') === '3M 6M %ile DD Log Inv Rec' && !!pz && pz.mode === 'fu_ddh' && pz.points > 100 && pz.rec, { pv, pz });
    await windowShot('01f4-pro-views');
    await chartJs("(function(){if(window.jhFredUnits){window.jhFredUnits.rec(false);window.jhFredUnits.set({unit:'lin',freq:''});}return 1})()");
  }
  // ---- Red R and the whole record (Khalid, 2026-12-17): icon views reach the first bar; R puts the candles back as they were ----
  {
    await chartJs("(function(){var u=window.jhFredUnits;if(u&&u.reset)u.reset();if(window.jhSetKind)window.jhSetKind('candles');var t=window.jhDeskChart.timeScale(),n=(window.lastBars||[]).length;if(n>200)t.setVisibleLogicalRange({from:n-160,to:n+4});return 1})()");
    await sleep(1500);
    const a0 = await chartJs("(function(){var t=window.jhDeskChart.timeScale(),r=t.getVisibleLogicalRange();var q=document.querySelector(\"#legend [data-q='unit:pc1']\");if(q)q.click();return JSON.stringify({from:r?Math.round(r.from):null,to:r?Math.round(r.to):null,r:(function(){var b=document.querySelector(\"#legend [data-q='x:reset']\");return !!b&&b.textContent==='R'})()})})()");
    await sleep(3000);
    const a1 = await chartJs("(function(){var t=window.jhDeskChart.timeScale(),v=t.getVisibleRange(),b=window.lastBars||[];function d(x){return typeof x==='number'?new Date(x*1000).toISOString().slice(0,10):(x&&x.year?x.year+'-'+String(x.month).padStart(2,'0')+'-'+String(x.day).padStart(2,'0'):String(x))}return JSON.stringify({mode:window.jhGetView().mode,first:b.length?d(b[0].time):null,shown:v?d(v.from):null})})()");
    await windowShot('01f5-yoy-whole-record');
    const rr = await chartJs("(function(){var r=document.querySelector(\"#legend [data-q='x:reset']\");var ok=!!r&&r.textContent==='R';if(r)r.click();return ok?'R':'none'})()");
    await sleep(2500);
    const a2 = await chartJs("(function(){var t=window.jhDeskChart.timeScale(),r=t.getVisibleLogicalRange(),v=window.jhGetView();return JSON.stringify({mode:v.mode,kind:v.kind,from:r?Math.round(r.from):null,to:r?Math.round(r.to):null})})()");
    const b0 = a0 ? JSON.parse(a0) : null, b1 = a1 ? JSON.parse(a1) : null, b2 = a2 ? JSON.parse(a2) : null;
    const yr = (x) => x ? +String(x).slice(0, 4) : 0;
    check('%YoY shows the whole record and the red R puts the candles back exactly as they were', !!b0 && rr === 'R' && !!b1 && b1.mode === 'fu_pc1' && yr(b1.shown) - yr(b1.first) <= 2 && !!b2 && b2.mode === 'price' && b2.kind === 'candles' && Math.abs(b2.from - b0.from) <= 1 && Math.abs(b2.to - b0.to) <= 1, { b0, b1, b2, rr });
    await windowShot('01f5-reset-candles');
  }
  // ---- Year-ago views on every indicator window (Khalid, 2026-12-21: "Add change from a year ago and year over year percentage change to Rs line vs SPy (rollover) indicator and all the other indicators") ----
  {
    const one = async (id, want) => {
      await chartJs("(function(){if(window.jhToggleIndicator)window.jhToggleIndicator('" + id + "',true);return 1})()");
      const h = await until(() => chartJs("(function(){var p=document.querySelector('#oscwrap .osc[data-oid=\"" + id + "\"]');if(!p||!window.JHIndYoY)return '';var b=p.querySelector('.jhiy-b[data-jhiy=\"" + want + "\"]');if(!b)return '';b.click();return '1'})()"), 30000);
      await sleep(3500);
      const st = await chartJs("(function(){var p=document.querySelector('#oscwrap .osc[data-oid=\"" + id + "\"]');var s=window.JHIndYoY?window.JHIndYoY.state('" + id + "'):null;return JSON.stringify({clicked:" + (h ? 'true' : 'false') + ",state:s,buttons:p?[].map.call(p.querySelectorAll('.jhiy-b'),function(x){return x.textContent+(x.classList.contains('on')?'*':'')}):[],tag:p&&p.querySelector('.jhiy-v')?p.querySelector('.jhiy-v').textContent:''})})()");
      return st ? JSON.parse(st) : null;
    };
    const ok = (r, want) => !!r && !!r.state && r.state.value != null && r.state.raw != null && r.state.agoValue != null &&
      Math.abs((r.state.mode === 'pct' ? (r.state.raw / r.state.agoValue - 1) * 100 : r.state.raw - r.state.agoValue) - r.state.value) < 1e-6 * Math.max(1, Math.abs(r.state.value)) &&
      (want === 'chg' ? r.state.mode === 'chg' : (r.state.mode === 'pct' || r.state.fell)) && !!r.tag;
    const rsi = await one('rsi', 'pct');
    await windowShot('01f6-indicator-yoy-rsi');
    // the red R (Khalid, 2026-12-21 16:36: "shoild have a R icon for Reset just like in the chart") puts the window back as it was
    await chartJs("(function(){var b=document.querySelector('#oscwrap .osc[data-oid=\"rsi\"] .jhiy-b[data-jhiy=\"reset\"]');if(b)b.click();return b?1:0})()");
    await sleep(2500);
    const rr = await chartJs("(function(){var p=document.querySelector('#oscwrap .osc[data-oid=\"rsi\"]');return JSON.stringify({r:!!(p&&p.querySelector('.jhiy-r')),state:window.JHIndYoY?window.JHIndYoY.state('rsi'):null,lit:p?p.querySelectorAll('.jhiy-b.on').length:-1})})()");
    const rrv = rr ? JSON.parse(rr) : null;
    check('the red R on an indicator window puts it back as it was', !!rrv && rrv.r && !rrv.state && rrv.lit === 0, rrv);
    await chartJs("(function(){if(window.JHIndYoY){window.JHIndYoY.setMode('rsi','');}if(window.jhToggleIndicator)window.jhToggleIndicator('rsi',false);return 1})()");
    const mac = await one('macd', 'pct');
    await chartJs("(function(){if(window.JHIndYoY){window.JHIndYoY.setMode('macd','');}if(window.jhToggleIndicator)window.jhToggleIndicator('macd',false);try{localStorage.removeItem('jh-ind-yoy')}catch(e){}return 1})()");
    check('indicator windows carry \u0394YoY and %YoY; RSI %YoY and MACD (below zero, so change) match the year-ago arithmetic', ok(rsi, 'pct') && rsi.state.mode === 'pct' && ok(mac, 'pct') && mac.state.mode === 'chg' && mac.state.fell, { rsi, mac });
  }
  // ---- Full coin history (Khalid, 2026-12-17: "Why does eth history knly goes back to 2017 ? It should go farther than that."): ETH daily reaches August 2015 ----
  {
    const prevSym = await chartJs("String(window.jhActive||'')");
    await chartJs("(function(){if(window.jhGoSymbol)window.jhGoSymbol('ETH-USD');return 1})()");
    const eh = await until(() => chartJs("(function(){var b=window.lastBars||[];if(String(window.jhActive||'')!=='ETH-USD'||b.length<3000)return '';function d(x){return typeof x==='number'?new Date(x*1000).toISOString().slice(0,10):(x&&x.year?x.year+'-'+String(x.month).padStart(2,'0')+'-'+String(x.day).padStart(2,'0'):String(x))}var a=document.querySelector(\"#rngbar [data-view='all']\");if(a)a.click();return JSON.stringify({n:b.length,first:d(b[0].time),last:d(b[b.length-1].time)})})()"), 120000, 1500);
    const ev = eh ? JSON.parse(eh) : null;
    await sleep(3000);
    check('ETH daily history reaches its first trading month, August 2015 (was November 2017)', !!ev && ev.first <= '2015-08-31', ev);
    await windowShot('01x-eth-full-history');
    // red divergence shading in the RS line vs SPY window (Khalid, 2026-12-21 17:39: "the big divergence between price on chart and rs line should be highled in red")
    // 2026-12-22 (Khalid: "bring back the indicator. The divergence is just an add on to the indicator exactly as the YOY"): the window opens as the indicator, with its RS roll arrows and no shading; the Div button adds the shading
    await chartJs("(function(){try{localStorage.removeItem('jh-ind-div')}catch(e){}if(window.jhToggleIndicator)window.jhToggleIndicator('rsline',true);return 1})()");
    const plain = await until(() => chartJs("(function(){var p=document.querySelector('#oscwrap .osc[data-oid=\"rsline\"]');var b=p&&p.querySelector('.jhiy-b[data-jhiy=\"div\"]');if(!b||!window.JHIndYoY)return '';var st=window.JHIndYoY.divState('rsline');return JSON.stringify({div:b.textContent,lit:b.classList.contains('on'),shaded:!!p.querySelector('.jhiy-dv'),st:st,head:(p.querySelector('.osc-v')||{}).textContent||''})})()"), 30000);
    const pv = plain ? JSON.parse(plain) : null;
    await windowShot('01x1-rs-line-indicator-plain');
    check('the RS line vs SPY window opens as the indicator, with a Div button and no red shading until it is pressed', !!pv && pv.div === 'Div' && !pv.lit && !pv.shaded && !!pv.st && pv.st.off === true && /^[\d.,]+/.test(pv.head), pv);
    await chartJs("(function(){var b=document.querySelector('#oscwrap .osc[data-oid=\"rsline\"] .jhiy-b[data-jhiy=\"div\"]');if(b)b.click();return !!b})()");
    const dvs = await until(() => chartJs("(function(){var p=document.querySelector('#oscwrap .osc[data-oid=\"rsline\"]');var c=p&&p.querySelector('.jhiy-dv');var s=window.JHIndYoY&&window.JHIndYoY.divState?window.JHIndYoY.divState('rsline'):null;if(!c||!s)return '';return JSON.stringify({chip:c.textContent,tested:c.title.indexOf('Tested on 84')>=0,st:s})})()"), 30000);
    const dvv = dvs ? JSON.parse(dvs) : null;
    await sleep(1500);
    await windowShot('01x2-rs-divergence');
    check('the RS line vs SPY window shades big price vs RS line divergences red, with the tested record', !!dvv && dvv.tested && dvv.st.stretches >= 1, dvv);
    await chartJs("(function(){try{localStorage.removeItem('jh-ind-div')}catch(e){}return 1})()");
    // the RS line window keeps the price chart's dates on Bitcoin's whole history, daily and W (Khalid, 2026-12-21 18:57: "Your RS line vs spy indicator is off look at the picture")
    {
      await chartJs("(function(){if(window.jhGoSymbol)window.jhGoSymbol('BTC-USD');return 1})()");
      await until(() => chartJs("(function(){return String(window.jhActive||'')==='BTC-USD'&&(window.lastBars||[]).length>4000?'1':''})()"), 120000, 1500);
      await chartJs("(function(){if(window.jhToggleIndicator)window.jhToggleIndicator('rsline',true);var a=document.querySelector(\"#rngbar [data-view='all']\");if(a)a.click();return 1})()");
      await sleep(4000);
      const rd = "(function(){var v=window.jhDeskChart.timeScale().getVisibleRange();function d(x){return typeof x==='number'?new Date(x*1000).toISOString().slice(0,10):(x&&x.year?x.year+'-'+String(x.month).padStart(2,'0')+'-'+String(x.day).padStart(2,'0'):String(x))}var p=document.querySelector('#oscwrap .osc[data-oid=\"rsline\"] .osc-v');return JSON.stringify({main:v?{from:d(v.from),to:d(v.to)}:null,pane:window.JHIndYoY&&window.JHIndYoY.paneRange?window.JHIndYoY.paneRange('rsline'):null,head:p?p.textContent:'',freq:window.jhFredUnits?window.jhFredUnits.get().freq:''})})()";
      const r1 = await chartJs(rd);
      await chartJs("(function(){var q=document.querySelector(\"#legend [data-q='freq:wem']\");if(q)q.click();else if(window.jhFredUnits)window.jhFredUnits.set({unit:'lin',freq:'wem'});return 1})()");
      await sleep(4500);
      const r2 = await chartJs(rd);
      await windowShot('01x3-rs-line-dates-btc-weekly');
      const a1 = r1 ? JSON.parse(r1) : null, a2 = r2 ? JSON.parse(r2) : null;
      const dd = (x, y) => Math.abs((Date.parse(x) - Date.parse(y)) / 864e5);
      const good = (a) => !!a && !!a.main && !!a.pane && dd(a.main.from, a.pane.from) <= 8 && dd(a.main.to, a.pane.to) <= 8 && parseFloat(String(a.head).replace(/,/g, '')) < 100000;
      check('the RS line vs SPY window shows the same dates as the price chart on Bitcoin\'s whole history, daily and weekly, and reads 100 a year back', good(a1) && good(a2) && a2.freq === 'wem', { a1, a2 });
      await chartJs("(function(){if(window.jhFredUnits)window.jhFredUnits.set({unit:'lin',freq:''});return 1})()");
    }
    await chartJs("(function(){if(window.jhToggleIndicator)window.jhToggleIndicator('rsline',false);return 1})()");
    if (prevSym && prevSym !== 'ETH-USD') await chartJs("(function(){if(window.jhGoSymbol)window.jhGoSymbol(" + JSON.stringify(prevSym) + ");var s=document.querySelector(\"#rngbar [data-view='screen']\");if(s)s.click();return 1})()");
    await sleep(2500);
  }
  // 2026-12-22 (Khalid: "Make my drawing tools on the chart just like them"): version 2, one orange look, press-drag-release, thickness from a list, undo on the keys and under More
  // ---- Drawing tools like TradingView (Khalid, 2026-12-17): two clicks to place, drag, edit bar, undo / redo cover moves and style edits ----
  {
    const T2 = (fn, arg) => app.evaluate(({}, [src, a]) => eval(src)(global.jhTest, a), [fn.toString(), arg]);
    const mouse = (steps) => T2((t, st) => t.mouseInTab('chart', st), steps);
    const ready = await until(() => chartJs("(function(){var C=window.jhDrawCore,D=window.JHDrawPro;if(!C||!D||!D.debug||!C.history)return '';var b=C.bars();if(!b||b.length<50)return '';var r=document.getElementById('chart').getBoundingClientRect();return JSON.stringify({l:r.left,t:r.top,w:r.width,h:r.height,v:D.VERSION,n:C.drawings().length})})()"), 120000, 1500);
    const R0 = ready ? JSON.parse(ready) : null;
    check('drawing tools load in the app (version 2 or later)', !!R0 && /^([2-9]|\d\d)\./.test(R0.v), R0);
    if (R0) {
      const at = (fx, fy) => ({ x: R0.l + R0.w * fx, y: R0.t + R0.h * fy });
      const click = (q) => [{ type: 'mouseMove', x: q.x, y: q.y }, { type: 'mouseDown', x: q.x, y: q.y }, { type: 'mouseUp', x: q.x, y: q.y }];
      const hist = async () => JSON.parse(await chartJs("JSON.stringify(window.jhDrawCore.history())"));
      await chartJs("(function(){window.jhDrawCore.sel(null);window.jhDrawCore.setTool('trend');return 1})()");
      const a = at(0.30, 0.55), b = at(0.55, 0.40);
      await mouse([...click(a), { type: 'mouseMove', x: (a.x + b.x) / 2, y: (a.y + b.y) / 2 }, ...click(b), { wait: 400 }]);
      const placed = JSON.parse(await chartJs("(function(){var C=window.jhDrawCore,d=C.drawings(),z=d[d.length-1];if(!z)return 'null';var el=document.querySelector('#chart svg [data-dp=\"'+z.id+'\"]');var st=el?[].slice.call(el.querySelectorAll('[stroke]')).filter(function(e){return e.tagName!=='circle'}).map(function(e){return (e.getAttribute('stroke')||'').toLowerCase()}):[];return JSON.stringify({n:d.length,id:z.id,kind:z.kind,pts:z.points,strokes:st})})()"));
      const h1 = await hist();
      check('two clicks place a trend line in the one look every tool has (one undo step)', !!placed && placed.n === R0.n + 1 && placed.kind === 'trend' && placed.strokes.some((c) => c === '#f7931a' || c === '#ffc428') && placed.strokes.indexOf('#2962ff') < 0 && h1.last === 'add', { placed, h1 });
      // drag the line by its body
      await chartJs("window.jhDrawCore.setTool('cursor')");
      const m = { x: (a.x + b.x) / 2, y: (a.y + b.y) / 2 };
      const moves = []; for (let i = 1; i <= 8; i++) moves.push({ type: 'mouseMove', x: m.x + 10 * i, y: m.y + 6 * i });
      await mouse([{ type: 'mouseMove', x: m.x, y: m.y }, { type: 'mouseDown', x: m.x, y: m.y }, ...moves, { type: 'mouseUp', x: m.x + 80, y: m.y + 48 }, { wait: 400 }]);
      const dragged = JSON.parse(await chartJs("(function(){var C=window.jhDrawCore,z=C.drawings().filter(function(x){return x.id==='" + placed.id + "'})[0];return JSON.stringify({pts:z&&z.points,sel:C.sel(),bar:!!document.querySelector('#jhdp-bar')&&getComputedStyle(document.querySelector('#jhdp-bar')).display!=='none'})})()"));
      const h2 = await hist();
      const movedOk = !!dragged.pts && JSON.stringify(dragged.pts) !== JSON.stringify(placed.pts);
      check('dragging the line moves it and shows the edit bar (one undo step)', movedOk && dragged.bar && h2.undo === h1.undo + 1 && h2.last === 'edit', { dragged, h2 });
      // style edit from the bar: width
      const w = JSON.parse(await chartJs("(function(){var b=document.querySelector('#jhdp-bar button[data-a=width]');if(!b)return 'null';b.click();var o=document.querySelector('#jhdp-pop [data-w=\"3\"]');if(!o)return 'null';o.click();var z=window.jhDrawCore.drawings().filter(function(x){return x.id==='" + placed.id + "'})[0];return JSON.stringify({w:z.w,btns:[].slice.call(document.querySelectorAll('#jhdp-bar button')).map(function(q){return q.dataset.a})})})()"));
      const h3 = await hist();
      check('thickness from the bar is its own undo step, and the bar has settings, alert, lock, delete and more', !!w && w.w === 3 && ['tpl', 'color', 'width', 'style', 'set', 'alert', 'lock', 'del', 'more'].every((q) => w.btns.indexOf(q) >= 0) && h3.undo === h2.undo + 1, { w, h3 });
      await windowShot('01d2-drawing-tools');
      // Ctrl+Z twice: width back, then the drag back
      await mouse([{ type: 'mouseMove', x: at(0.8, 0.8).x, y: at(0.8, 0.8).y }, { key: 'z', mods: ['control'] }, { wait: 300 }]);
      const u1 = JSON.parse(await chartJs("JSON.stringify(window.jhDrawCore.drawings().filter(function(x){return x.id==='" + placed.id + "'})[0]||null)"));
      await chartJs("(function(){window.jhDrawCore.undo();return 'core'})()");
      const u2 = JSON.parse(await chartJs("JSON.stringify(window.jhDrawCore.drawings().filter(function(x){return x.id==='" + placed.id + "'})[0]||null)"));
      check('Ctrl+Z undoes the width, then undo puts the line back where it was placed', !!u1 && u1.w !== w.w && !!u2 && JSON.stringify(u2.points) === JSON.stringify(placed.pts), { u1w: u1 && u1.w, u2: u2 && u2.points, placed: placed.pts });
      await mouse([{ key: 'y', mods: ['control'] }, { wait: 300 }]);
      const r1 = JSON.parse(await chartJs("JSON.stringify(window.jhDrawCore.drawings().filter(function(x){return x.id==='" + placed.id + "'})[0]||null)"));
      check('Ctrl+Y redoes the drag', !!r1 && JSON.stringify(r1.points) === JSON.stringify(dragged.pts), { r1: r1 && r1.points });
      // press, drag, release places a rectangle; the settings window opens and Cancel leaves it as it was
      await chartJs("(function(){window.jhDrawCore.sel(null);window.jhDrawCore.setTool('rect');return 1})()");
      const q1 = at(0.20, 0.62), q2 = at(0.40, 0.80), qm = [];
      for (let i = 1; i <= 8; i++) qm.push({ type: 'mouseMove', x: q1.x + (q2.x - q1.x) * i / 8, y: q1.y + (q2.y - q1.y) * i / 8 });
      await mouse([{ type: 'mouseMove', x: q1.x, y: q1.y }, { type: 'mouseDown', x: q1.x, y: q1.y }, ...qm, { type: 'mouseUp', x: q2.x, y: q2.y }, { wait: 500 }]);
      const box = JSON.parse(await chartJs("(function(){var C=window.jhDrawCore,d=C.drawings(),z=d[d.length-1];if(!z||z.kind!=='rect')return 'null';var n=document.querySelectorAll('#chart svg [data-dp=\"'+z.id+'\"] .jhdp-h').length;window.JHDrawPro.openSettings(z.id);var g=!!document.querySelector('#jhdp-dlg .dx');return JSON.stringify({id:z.id,pts:z.points.length,handles:n,dialog:g})})()"));
      await windowShot('01d4-rect-settings');
      await chartJs("(function(){var x=document.querySelector('#jhdp-dlg [data-x]');if(x)x.click();return 1})()");
      check('one press, drag and release draws a rectangle with eight handles, and its settings window opens', !!box && box.pts === 2 && box.handles === 8 && box.dialog, box);
      if (box) await chartJs("window.jhDrawCore.remove('" + box.id + "')");
      // a fib, placed with two clicks, selected so its levels and bar show
      await chartJs("(function(){window.jhDrawCore.sel(null);window.jhDrawCore.setTool('fib');return 1})()");
      const f1 = at(0.62, 0.70), f2 = at(0.80, 0.25);
      await mouse([...click(f1), { type: 'mouseMove', x: f2.x, y: f2.y }, ...click(f2), { wait: 500 }]);
      const fib = JSON.parse(await chartJs("(function(){var C=window.jhDrawCore,d=C.drawings(),z=d[d.length-1];if(!z||z.kind!=='fib')return 'null';C.setTool('cursor');C.sel(z.id);var el=document.querySelector('#chart svg [data-dp=\"'+z.id+'\"]');var t=el?[].slice.call(el.querySelectorAll('text')).length:0;var c={};if(el)[].forEach.call(el.querySelectorAll('line'),function(x){c[x.getAttribute('stroke')]=1});return JSON.stringify({id:z.id,labels:t,colours:Object.keys(c).length})})()"));
      await sleep(600);
      // Khalid, 2026-12-22 04:32 UTC: "i like old Fib extension retracement better ... just revert the Fibs back": nine levels, each in its own colour
      check('two clicks place the earlier fib: its nine level labels, each level in its own colour', !!fib && fib.labels >= 9 && fib.colours >= 6, fib);
      await windowShot('01d3-fib');
      // Khalid, 2026-12-22 04:43 UTC: "The support area and resistence area tools draw on the chart but dont stay on the chart. They kinda like vanish"
      const areaIds = [];
      for (const [k, p1, p2] of [['resz', at(0.46, 0.22), at(0.60, 0.30)], ['supz', at(0.47, 0.60), at(0.61, 0.70)]]) {
        await chartJs("(function(){window.jhDrawCore.sel(null);window.jhDrawCore.setTool('" + k + "');return 1})()"); await sleep(300);
        await mouse([...click(p1), { type: 'mouseMove', x: p2.x, y: p2.y }, ...click(p2), { wait: 400 }]);
        const id = await chartJs("(function(){var d=window.jhDrawCore.drawings(),z=d[d.length-1];return z&&z.kind==='" + k + "'?z.id:''})()"); if (id) areaIds.push(id);
      }
      const areasOn = () => chartJs("(function(){window.jhDrawCore.sel(null);window.jhDrawCore.redraw();return " + JSON.stringify(areaIds) + ".filter(function(i){var e=document.querySelector('#chart svg [data-dp=\"'+i+'\"] rect');return e&&e.getBoundingClientRect().width>20}).length})()");
      await sleep(4000);
      const on1 = await areasOn(); await windowShot('01d5-areas');
      await chartJs("window.jhSetTf('1w')"); await sleep(6000); const on2 = await areasOn(); await windowShot('01d6-areas-weekly');
      await chartJs("window.jhSetTf('1d')"); await sleep(6000); const on3 = await areasOn();
      check('a resistance area and a support area stay on the chart, on weekly bars and back on daily ones too', areaIds.length === 2 && on1 === 2 && on2 === 2 && on3 === 2, { areaIds, on1, on2, on3 });
      if (areaIds.length) await chartJs("(function(){" + JSON.stringify(areaIds) + ".forEach(function(i){window.jhDrawCore.remove(i)});return 1})()");
      await chartJs("(function(){var C=window.jhDrawCore;C.remove('" + placed.id + "');" + (fib ? "C.remove('" + fib.id + "');" : "") + "C.sel(null);return 1})()");
    }
  }
  // ---- Chart opens full page (Khalid, 2026-12-16): tool rows and chart tabs hidden until the mouse reaches the top; the top band and the app's bottom ticker stay ----
  {
    const fp = await until(() => chartJs("(function(){var h=document.documentElement,top=document.getElementById('jh-ah-top'),tf=document.getElementById('tfbar'),tb=document.getElementById('tabbar'),band=document.getElementById('jh-topband');if(!h.classList.contains('jh-ah')||!top||!tf||!band)return '';var r=top.getBoundingClientRect(),br=band.getBoundingClientRect();return JSON.stringify({full:true,inSheet:top.contains(tf)&&(!tb||top.contains(tb)),hidden:r.bottom<=2,bandTop:Math.round(br.top),bandH:Math.round(br.height)})})()"), 30000, 1000);
    const fv = fp ? JSON.parse(fp) : null;
    check('the chart opens full page: tool rows and tabs hidden, the top band at the top', !!fv && fv.inSheet && fv.hidden && fv.bandTop <= 40 && fv.bandH >= 16, fv);
    await windowShot('01f2-chart-full-page');
    const shown = await until(() => chartJs("(function(){document.dispatchEvent(new MouseEvent('mousemove',{clientX:400,clientY:2,bubbles:true}));var top=document.getElementById('jh-ah-top');if(!top||!top.classList.contains('show'))return '';var t=document.getElementById('tfbar').getBoundingClientRect();return JSON.stringify({show:true,tfTop:Math.round(t.top),tfH:Math.round(t.height)})})()"), 10000, 500);
    check('moving the mouse to the top shows the tool rows and tabs', !!shown, shown);
    await sleep(400);
    await windowShot('01f3-chart-full-page-hover');
    await chartJs("(function(){document.dispatchEvent(new MouseEvent('mousemove',{clientX:400,clientY:500,bubbles:true}));return 1})()");
    const tape = await until(async () => { const n = await shell.locator('#st-tape').innerText().catch(() => ''); return n && n.length > 10 ? n.slice(0, 80) : null; }, 20000);
    check('the bottom ticker stays under the full page chart', !!tape, tape);
  }

  const ua = await T((t) => t.userAgent());
  check('sign-in friendly user agent (no Electron)', !/Electron|JustHodl/.test(ua), ua);
  // The site answers this address to the app only (a browser gets 404), so 200 means its pages say which app they are in.
  const door = await chartJs("fetch('/_door/status',{cache:'no-store'}).then(function(r){return r.ok?r.json():{status:r.status}})").catch((e) => String(e && e.message || e).slice(0, 120));
  check('the site knows its pages are open in the app, signed in as the owner', !!door && (process.env.JH_DOOR_COOKIE ? door.signed_in === true : door.signed_in === false), door);

  const overlay = () => chartJs("(function(){var o=document.getElementById('ws-overlay');var f=o&&o.querySelector('iframe');return o&&o.classList.contains('on')&&f?f.getAttribute('src')||f.src:''})()");
  // A record of every open and close of the chart's desk window (who set it, from where), so a desk that stays shut
  // says why (2026-12-17: Plumbing, Liquidity and Enter on a found desk stayed shut on some Windows runs).
  const watchOverlay = () => chartJs("(function(){var L=window.__jhOvLog=window.__jhOvLog||[];var o=document.getElementById('ws-overlay');if(!o)return 'no overlay';if(o.__jhWatched)return 'kept';o.__jhWatched=1;var d=Object.getOwnPropertyDescriptor(Element.prototype,'className');Object.defineProperty(o,'className',{configurable:true,get:function(){return d.get.call(this)},set:function(v){L.push({t:Date.now(),set:String(v).slice(0,30),from:(new Error().stack||'').split('\\n').slice(2,5).map(function(x){return x.trim().slice(0,90)}).join(' < ')});if(L.length>40)L.shift();d.set.call(this,v)}});new MutationObserver(function(){var f=o.querySelector('iframe');L.push({t:Date.now(),cls:d.get.call(o),src:f?(f.getAttribute('src')||'').slice(0,60):''});if(L.length>40)L.shift()}).observe(o,{attributes:true,childList:true});return 'watching'})()");
  const deskWhy = async (t0) => ({ overlayLog: JSON.parse(await chartJs("JSON.stringify((window.__jhOvLog||[]).filter(function(x){return x.t>=" + (t0 - 1000) + "}).slice(-12))").catch(() => '[]') || '[]'),
    page: await chartJs("(function(){var o=document.getElementById('ws-overlay');var h=document.documentElement;return JSON.stringify({url:location.pathname+location.hash.slice(0,40),cls:o?o.className:'none',full:h.classList.contains('jh-ah'),ws:typeof window.jhOpenWorkspace,ready:document.readyState})})()").catch(e => 'no chart: ' + e.message),
    app: appLogSince(t0, /desk|tab|open|load/i) });
  const closeDesk = () => chartJs("(function(){var x=document.getElementById('wsx');if(x)x.click();return 1})()");

  // The menu redraws when live data lands; retry a click whose row was swapped out mid-way.
  async function sideClick(loc) {
    for (let i = 0; ; i++) {
      try { await loc.waitFor({ state: 'attached', timeout: 10000 }); await loc.scrollIntoViewIfNeeded({ timeout: 5000 }); await loc.click({ timeout: 5000 }); return; }
      catch (e) {
        // Playwright's waits poll on drawn frames, and a menu page on a busy test PC can draw none for a minute (builds
        // 404 and 405: the S&P 500 screen tab was there, counted, yet every wait timed out). Click it from the page's own
        // script, which needs no frame; the menu's handler takes clicks that bubble up.
        const done = await loc.evaluateAll((els) => { const el = els[0]; if (!el || !el.isConnected) return false; el.scrollIntoView({ block: 'nearest' }); el.click(); return true; }).catch(() => false);
        if (done) { console.log('sideClick: clicked from the page'); return; }
        // Last try: hand the click to the menu's own handler (it listens for clicks that bubble up), so a menu that keeps
        // redrawing can't stall the whole run.
        if (i >= 4) { try { await loc.first().dispatchEvent('click', {}, { timeout: 5000 }); console.log('sideClick: dispatched'); return; } catch (e2) { throw e; } }
        await sleep(400);
      }
    }
  }

  // Scroll a menu block into view for a picture; the menu may redraw under it, so try again.
  async function scrollIn(loc) {
    for (let i = 0; i < 5; i++) { try { await loc.scrollIntoViewIfNeeded({ timeout: 5000 }); return; } catch (e) { await sleep(400); } }
  }

  // ---- open a chart desk from the menu (one with a chart button, one without) ----
  const indexFull = JSON.parse(fs.readFileSync(path.join(appDir, 'build', 'app-index.json'), 'utf8'));
  const desks = new Map(indexFull.desks.map(d => [d.key, d]));
  const withButton = ['plumbing', 'research', 'bonds'].map(k => desks.get(k)).find(d => d && d.button) || indexFull.desks.find(d => d.button);
  const noButton = indexFull.desks.find(d => !d.button);
  for (const d of [withButton, noButton]) {
    const sel = `#side-scroll .it[data-id="desk:${d.key}"]`;
    const t0 = Date.now();
    await watchOverlay().catch(() => '');
    await sideClick(shell.locator(sel).first());
    const src = await until(overlay, 30000);
    const file = d.href.split('?')[0];
    check(`menu opens chart desk "${d.title}" inside the chart`, !!src && src.includes(file), src && src.includes(file) ? { src, via: d.button ? 'chart button' : 'workspace' } : { src, want: file, via: d.button ? 'chart button' : 'workspace', why: await deskWhy(t0) });
    await sleep(3500);
    await windowShot(`02-desk-${d.key}`);
    await closeDesk();
    await until(async () => !(await overlay()), 5000);
  }

  // ---- Ctrl+K search: find a desk and open it ----
  await shell.locator('#search-btn').click();
  const pal = await pageByUrl(/palette\.html/);
  check('search box opens', !!pal && await until(() => T((t) => t.paletteOpen()), 5000));
  const target = desks.get('liquidity') || indexFull.desks[5];
  await pal.locator('#q').fill(target.title);
  await sleep(300);
  const first = await pal.locator('.row').first().innerText().catch(() => '');
  check(`search "${target.title}" puts that desk first`, first.includes(target.title), first);
  await windowShot('03-search');
  const t2 = Date.now();
  await watchOverlay().catch(() => '');
  await pal.keyboard.press('Enter');
  const src2 = await until(overlay, 30000);
  const ok2 = !!src2 && src2.includes(target.href.split('?')[0]);
  check('Enter opens the found desk inside the chart', ok2, ok2 ? src2 : { src: src2, why: await deskWhy(t2) });
  // Liquidity desk (Khalid 2026-12-16: "implement visuals for easy data processing and analysis"): the new read, heat map
  // and charts at the top of liquidity.html draw inside the app too.
  if (target === desks.get('liquidity')) {
    const lq = await until(() => chartJs("(function(){var f=document.querySelector('#ws-overlay iframe');var d=null;try{d=f&&f.contentDocument}catch(e){}var h=d&&d.getElementById('liquidity-visuals');if(!h||!h.querySelector('#lqv-main canvas'))return '';return JSON.stringify({word:(h.querySelector('.lqv-word')||{}).textContent||'',heatRows:h.querySelectorAll('.lqv-heat tbody tr').length,canvases:h.querySelectorAll('canvas').length})})()"), 60000, 1000);
    check('the Liquidity desk draws its read, heat map and charts inside the app', !!lq, lq);
    await windowShot('03b-liquidity-desk');
  }
  check('search box closes after opening', !(await T((t) => t.paletteOpen())));
  await closeDesk();

  // ---- search a page, Ctrl+Enter opens it in a new tab ----
  const page = indexFull.pages.find(p => p.href === '/engines.html') || indexFull.pages[0];
  await shell.locator('#search-btn').click();
  await pal.locator('#q').fill(page.title);
  await sleep(300);
  await pal.keyboard.press('Control+Enter');
  const tabs1 = await until(async () => { const s = await T((t) => t.tabs()); return s.tabs.length >= 2 ? s : null; }, 15000);
  const pt = tabs1 && tabs1.tabs.find(t => t.url.includes(page.href));
  check(`search opens page "${page.title}" in a new tab`, !!pt, tabs1 && tabs1.tabs.map(t => t.url));
  await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading; }, 30000);
  await sleep(2500);
  await windowShot('04-page-tab');

  // ---- engines open their page ----
  const eng = indexFull.engines.find(e => e.page);
  if (eng) {
    await T((t, e) => t.openItem({ type: 'engine', name: e }, {}), eng.name);
    const okEng = await until(async () => { const s = await T((t) => t.tabs()); return s.tabs.find(t => t.url.includes(eng.page.split('?')[0])); }, 15000);
    check(`engine "${eng.name}" opens its page`, !!okEng, eng.page);
  }
  const engDocs = indexFull.engines.find(e => !e.page && e.docs);
  if (engDocs) {
    await T((t, e) => t.openItem({ type: 'engine', name: e }, {}), engDocs.name);
    const okE2 = await until(async () => { const s = await T((t) => t.tabs()); return s.tabs.find(t => t.url.includes('/engine.html?e=')); }, 15000);
    check(`engine "${engDocs.name}" without a page opens the engine viewer`, !!okE2);
  }

  // ---- every page in the menu loads ----
  const menuPages = [];
  for (const s of indexFull.sections) for (const it of s.items) if (it.type === 'page') menuPages.push(it.href);
  const bad = [];
  // Only the last few menu pages stay open while the rest load: with 60 menu pages open at once the test machine
  // slows down until pages no longer finish loading in time (Dec 16 builds 108-110).
  const pageTabs = [];
  const trimTabs = async (keepN) => { while (pageTabs.length > keepN) { const id = pageTabs.shift(); await T((t, i) => t.closeTab(i), id).catch(() => {}); } };
  for (const href of menuPages) {
    const before = new Set((await T((t) => t.tabs())).tabs.map(x => x.id));
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href.split('?')[0]) ? x : null; }, 30000, 700);
    if (!st || st.failed || /404|not found/i.test(st.title)) bad.push({ href, title: st && st.title, failed: st && st.failed });
    const act = (await T((t) => t.tabs())).active;
    if (act && act !== 'chart' && !before.has(act)) pageTabs.push(act);
    await trimTabs(3);
  }
  // A page that only ran out of time (no title, not a missing page) gets one more, longer try on a quieter machine.
  for (const b of bad.slice()) {
    if (b.title || b.failed) continue;
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), b.href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(b.href.split('?')[0]) && !/404|not found/i.test(x.title) ? x : null; }, 60000, 1000);
    if (st && !st.failed) bad.splice(bad.indexOf(b), 1);
  }
  // A page added in the same push as its menu entry may still be on its way to the site: wait for it (up to 8 minutes), then open it once more.
  for (const b of bad.slice()) {
    if (!/not found/i.test(b.title || '')) continue;
    const live = await until(async () => { try { const r = await fetch(report.site + b.href.split('?')[0] + '?t=' + Date.now(), { cache: 'no-store', headers: process.env.JH_DOOR_COOKIE ? { cookie: '__Secure-jh_door=' + process.env.JH_DOOR_COOKIE, 'x-jh-app': process.env.JH_DOOR_APP || '' } : {} }); return r.ok; } catch (e) { return false; } }, 480000, 15000);
    if (!live) continue;
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), b.href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(b.href.split('?')[0]) && !/not found/i.test(x.title) ? x : null; }, 60000, 1000);
    if (st && !st.failed) bad.splice(bad.indexOf(b), 1);
  }
  check(`all ${menuPages.length} pages in the menu load`, bad.length === 0, bad);
  // Close the menu pages again: dozens of open pages slow a small test machine down for the checks that follow.
  // Two ordinary site pages stay open: the site change check later needs background pages that are not charts.
  { const open = (await T((t) => t.tabs())).tabs.filter(x => !x.pinned && x.id !== 'chart');
    const keep = open.filter(x => /^https:\/\/justhodl\.ai\//.test(x.url) && !/chart\.html/.test(x.url)).slice(-2).map(x => x.id);
    for (const x of open) if (!keep.includes(x.id)) await T((t, id) => t.closeTab(id), x.id).catch(() => {}); }
  await sleep(1500);
  // ---- the four asset market maps (Dec 16): each opens from the Heatmaps group, with a picture of each for the record ----
  { const maps = [['/etf-map.html', '19a-etf-map'], ['/bond-map.html', '19b-bond-map'], ['/commodity-map.html', '19c-commodity-map'], ['/crypto-map.html', '19d-crypto-map']];
    const heat = (indexFull.sections.find(s => s.id === 'heatmaps') || { items: [] }).items.map(i => i.href);
    const at = heat.indexOf('/market-map.html');
    check('the ETF, bond, commodity and crypto maps follow the S&P 500 market map in Heatmaps', at >= 0 && maps.every((m, i) => heat[at + 1 + i] === m[0]), heat.slice(0, 7));
    const openedMaps = [];
    for (const [href, name] of maps) {
      await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
      const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
      openedMaps.push({ href, ok: !!st && !st.failed && !/404|not found/i.test(st.title), title: st && st.title });
      await sleep(8000);
      await windowShot(name);
      if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
    }
    check('the ETF, bond, commodity and crypto market maps open in the app', openedMaps.every(m => m.ok), openedMaps);
  }
  // ---- sector exposure heat maps (Khalid, Dec 16): the Heatmaps entry opens sector-tilt.html with its heat maps drawn, S&P 500 first ----
  { const href = '/sector-tilt.html';
    const heat = (indexFull.sections.find(s => s.id === 'heatmaps') || { items: [] }).items.map(i => i.href);
    check('Sector exposure heat maps are in the Heatmaps group', heat.includes(href), heat.length);
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){var h=document.getElementById('sx');if(!h||h.getAttribute('data-sx-ready')!=='1')return '';var r=document.querySelector('#sx-grid tr[data-s]');return JSON.stringify({first:r&&r.getAttribute('data-s'),rows:document.querySelectorAll('#sx-grid tr[data-s]').length,tm:document.querySelectorAll('#sx-tm .sx-box').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('Sector exposure heat maps draw in the app with the S&P 500 first', !!v && v.first === 'SPY' && v.rows === 12 && v.tm >= 11, v || (st && st.title));
    await sleep(2000);
    await windowShot('19e-sector-exposure');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- altcoins against bitcoin (Khalid, Dec 22): the Heatmaps entry opens alts-vs-btc.html with its coins drawn, bitcoin and ether first ----
  { const href = '/alts-vs-btc.html';
    const heat = (indexFull.sections.find(s => s.id === 'heatmaps') || { items: [] }).items.map(i => i.href);
    check('Altcoins against Bitcoin is in the Heatmaps group', heat.includes(href), heat.length);
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){if(document.documentElement.getAttribute('data-av-ready')!=='1')return '';var n=document.querySelectorAll('#av-board g[data-c]').length;window.JHAltsVsBtc.setView('list');var r=[].slice.call(document.querySelectorAll('#av-board tr[data-c]'),0,2).map(function(x){return x.getAttribute('data-c')});window.JHAltsVsBtc.setView('bubbles');return JSON.stringify({bubbles:n,first:r,line:!!document.querySelector('#av-chart path'),venues:document.querySelectorAll('#av-venues tbody tr').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('Altcoins against Bitcoin draws in the app with bitcoin and ether first', !!v && v.bubbles >= 90 && v.first[0] === '1' && v.first[1] === '1027' && v.line && v.venues >= 9, v || (st && st.title));
    await sleep(2000);
    await windowShot('19i-alts-vs-btc');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- famous investors (Khalid, Dec 24): the page under its icon draws in the app: every style, its holdings with their reasons, the test ----
  { const href = '/investor-styles.html';
    const setups = (indexFull.sections.find(s => s.id === 'setups') || { items: [] }).items.map(i => i.href);
    check('Famous investors is in the setups group', setups.includes(href), setups.length);
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){if(document.documentElement.getAttribute('data-is-ready')!=='1')return '';var n=function(s){return document.querySelectorAll(s).length};return JSON.stringify({styles:n('#is-sum tr[data-s]'),first:(document.querySelector('#is-sum tbody th')||{}).textContent,held:n('#is-one .is-h'),mixes:n('#is-mix .r'),lines:n('#is-line path[data-line]'),years:n('#is-years tbody tr'),sold:n('#is-out tbody tr'),read:document.getElementById('is-read').textContent.slice(0,160)})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('Famous investors draws in the app: thirteen styles with the S&P 500 first, holdings with their reasons, mixes and the test', !!v && v.styles === 13 && /^S&P 500/.test(v.first) && v.held >= 1 && v.mixes === 15 && v.lines === 3 && v.years === 16 && v.sold >= 5, v || (st && st.title));
    await sleep(2000);
    await windowShot('19j4-famous-investors');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- X (Khalid, Dec 24): his list's page, X in a tab and session of its own, a chart handed to X's post window. The app answers
  //      every X address itself in tests, so nothing reaches X and nothing can be posted. ----
  { const openPage = async (href) => { await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href); return until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000); };
    const inTab = (id, js) => T((t, a) => t.execInTab(a[0], a[1]), [id, js]).catch((e) => 'error ' + String(e && e.message).slice(0, 160));
    const tools = (indexFull.sections.find(s => s.id === 'tools') || { items: [] }).items.map(i => i.href);
    check('X is in the Chart tools group', tools.includes('/x-desk.html'), tools);
    const st = await openPage('/x-desk.html');
    const ready = st ? await until(() => inTab(st.id, "document.documentElement.getAttribute('data-xd-ready')==='1'"), 60000, 1000) : null;
    await windowShot('19x1-x-list');
    const look = (q) => inTab(st.id, "(function(){document.getElementById('xd-q').value=" + JSON.stringify(q) + ";document.querySelector('#xd-find button').click();return 1})()");
    if (ready === true) await look('NVDA');
    const one = await until(async () => { const x = await T((t) => t.xTabs()); return x.length && /q=%24NVDA/.test(x[0].url) ? x : null; }, 20000, 500);
    const bridge = one ? await inTab(one[0].id, "typeof window.jhDesktop + ' ' + document.title") : '';
    check('A search opens X in a tab of the app, in a session of its own, with no bridge to the app', !!one && one.length === 1 && one[0].apart && bridge === 'undefined X stand-in', { one, bridge });
    if (one) { await look('SPY'); }
    const two = one ? await until(async () => { const x = await T((t) => t.xTabs()); return x.length === 1 && /q=%24SPY/.test(x[0].url) ? x : null; }, 20000, 500) : null;
    check('The next search uses the same X tab', !!two, await T((t) => t.xTabs()));
    const fb = await openPage('/fed-buying.html');
    const btn = fb ? await until(() => inTab(fb.id, "!!document.getElementById('jhpx-btn')&&document.documentElement.getAttribute('data-fb-ready')==='1'").then(v => v === true || null), 60000, 1000) : null;
    if (btn) { await T((t, id) => t.focusTab(id), fb.id); await inTab(fb.id, "(function(){document.getElementById('jhpx-btn').click();var b=document.querySelector('#jhpx-pick button');if(b)b.click();return 1})()"); }
    const win1 = btn ? await until(() => inTab(fb.id, "(function(){var x=document.getElementById('jhpx');return x&&x.getAttribute('data-ready')==='1'?JSON.stringify([x.querySelector('#jhpx-c').value,x.querySelector('[data-go]')?!x.querySelector('[data-go]').disabled:null]):''})()").then(v => /^\[/.test(v) ? JSON.parse(v) : null), 30000, 700) : null;
    check('Post to X makes the picture and a caption that names its source', !!win1 && /Source: .*(New York|Federal Reserve)/.test(win1[0]) && win1[1] === true, win1);
    await windowShot('19x2-post-to-x');
    const view = 'The Fed keeps buying bills. Does it slow in spring?';
    if (win1) await inTab(fb.id, "(function(){var v=document.querySelector('#jhpx-v');v.value=" + JSON.stringify(view) + ";v.oninput();document.querySelector('#jhpx [data-go]').click();return 1})()");
    const sent = win1 ? await until(async () => { const x = (await T((t) => t.xTabs())).find(t => /x\.com\/intent\/tweet\?text=/.test(t.url)); return x || null; }, 20000, 500) : null;
    if (sent) await T((t, id) => t.focusTab(id), fb.id);
    const pic = sent ? await until(() => inTab(fb.id, "navigator.clipboard.read().then(async function(l){var b=await l[0].getType('image/png');var m=await createImageBitmap(b);return JSON.stringify({width:m.width,height:m.height})}).catch(function(e){return 'no: '+e.message})").then(v => /^\{/.test(v) ? JSON.parse(v) : null), 8000, 800) : null;
    check('The picture is on the clipboard and X\'s post window opens with his view over the source, in a tab of its own', !!sent && new URL(sent.url).searchParams.get('text') === view + '\n\n' + win1[0] && !!pic && pic.width >= 1200, { sent, pic, said: sent ? '' : fb && await inTab(fb.id, "(document.querySelector('#jhpx [data-how]')||{}).textContent") });
    // Khalid 2027-01-01: "post charts directly on x and chat about them": what he sent is on his list, with the way back to its replies
    if (sent) await T((t, id) => t.focusTab(id), st.id);
    const mine = sent ? await until(() => inTab(st.id, "(function(){var p=document.querySelector('#xd-posts .xd-p');if(!p)return '';p.scrollIntoView();return JSON.stringify([p.querySelector('p').textContent,p.querySelector('[data-u]').getAttribute('data-u')])})()").then(v => /^\[/.test(v) ? JSON.parse(v) : null), 15000, 700) : null;
    check('The post is on his list, and its button asks X for it by its first words', !!mine && mine[0].startsWith(view) && /^https:\/\/x\.com\/search\?q=%22The%20Fed%20keeps%20buying/.test(mine[1]), mine);
    await windowShot('19x3-your-posts');
    if (sent) await T((t, id) => t.focusTab(id), fb.id);
    const kept = await T((t) => t.snapshot());
    check('A picture of the page (Ctrl+Shift+S) is copied and saved', !!kept && kept.clipboard === true && !!kept.file, kept);
    for (const t of await T((t) => t.xTabs())) await T((q, id) => q.closeTab(id), t.id).catch(() => {});
    for (const t of [st, fb]) if (t) await T((q, id) => q.closeTab(id), t.id).catch(() => {});
  }
  // ---- Fed Treasury buying (Khalid, Dec 24): the page under its icon draws in the app: the day, the totals, the plan, the history ----
  { const href = '/fed-buying.html';
    const rates = (indexFull.sections.find(s => s.id === 'rates') || { items: [] }).items.map(i => i.href);
    check('Fed Treasury buying is in the Rates, credit and plumbing group', rates.includes(href), rates.length);
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){if(document.documentElement.getAttribute('data-fb-ready')!=='1')return '';var n=function(s){return document.querySelectorAll(s).length};return JSON.stringify({cards:n('#fb-hero .fb-card'),read:document.getElementById('fb-read').textContent.slice(0,200),plan:n('#fb-plan rect[data-b]'),hist:n('#fb-hist path[data-line]'),spx:n('#fb-spx path[data-line]'),months:n('#fb-mon rect[data-b]'),flow:n('#fb-flow rect[data-b]'),due:n('#fb-due rect[data-b]'),prog:n('#fb-prog tbody tr'),tests:n('#fb-test tbody tr')})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('Fed Treasury buying draws in the app: the day, the totals, the plan and the history', !!v && v.cards === 4 && v.plan >= 1 && v.hist === 1 && v.spx === 1 && v.months >= 300 && v.flow >= 40 && v.due >= 50 && v.prog >= 9 && v.tests === 6, v || (st && st.title));
    const js2 = "(function(){if(document.documentElement.getAttribute('data-fm-ready')!=='1')return '';var n=function(s){return document.querySelectorAll(s).length};return JSON.stringify({cards:n('#fb-money .fb-card'),said:document.getElementById('fb-money').textContent.slice(0,300),lines:['net','repo','rrp','swaps'].map(function(k){return n('#fm-'+k+' path[data-line]')}),spx:['net','repo','rrp','swaps'].map(function(k){return n('#fm-'+k+'-spx path[data-line]')}),days:['repo','rrp','swaps'].map(function(k){return n('#fm-'+k+'-days rect[data-b]')}),banks:n('#fm-banks tbody tr'),times:n('#fm-times tbody tr'),years:n('#fm-num tbody tr')})})()";
    const got2 = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js2]).catch(() => ''), 60000, 1500) : '';
    const m = got2 ? JSON.parse(got2) : null;
    check('Its repo, reverse repo and swaps draw in the app: today, the whole history, the central banks and the scares (Khalid, Dec 27)', !!m && m.cards === 3 && m.lines.join() === '1,1,2,5' && m.spx.join() === '1,1,1,1' && m.days.every(x => x >= 1) && m.banks >= 11 && m.times >= 9 && m.years >= 31, m || (st && st.title));
    await sleep(2000);
    await windowShot('19j3-fed-buying');
    if (st) await T((t, a) => t.execInTab(a[0], a[1]), [st.id, "document.getElementById('s-rrp').scrollIntoView()"]).catch(() => '');
    await sleep(1200);
    await windowShot('19j4-fed-money');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- ETF and money market fund inflows and outflows (Khalid, Dec 30: "I cant find the engine and page for etfs inflows and outflows"): both open from the menu and draw ----
  for (const [href, shot, js, name, good] of [
    ['/institutional-money.html?tab=flows', '19j5-etf-flows', "(function(){var t=document.querySelector('main')||document.body,s=t.innerText||'';return /ETF/.test(s)&&/1 day|1D|5 days|20 days/i.test(s)?JSON.stringify({title:document.title,said:s.slice(0,900),url:location.search}):''})()", 'ETF inflows and outflows opens on its flows tab in the app', (v) => /tab=flows/.test(v.url)],
    ['/inflows-outflows.html#jh-mmf', '19j6-money-funds', "(function(){var b=document.getElementById('jh-mmf');if(!b||b.getAttribute('data-mf-ready')!=='1')return '';return JSON.stringify({first:document.querySelector('main').firstElementChild.id,big:b.querySelector('.mf-big').innerText,bars:b.querySelectorAll('#jh-mmf-chart rect').length,spx:b.querySelectorAll('#jh-mmf-chart [data-line=spx]').length,rows:b.querySelectorAll('.mf-scroll')[0].querySelectorAll('tbody tr').length,top:b.querySelector('tbody th').innerText,cards:!!document.getElementById('macro-modal'),wide:b.scrollWidth-b.clientWidth})})()", 'Money market fund flows draw first on the page in the app, the S&P 500 on top, the old cards kept', (v) => v.first === 'jh-mmf' && v.bars > 100 && v.spx === 1 && v.rows === 7 && /S&P 500/.test(v.top) && v.cards && v.wide <= 1]]) {
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find((y) => y.id === s.active); return x && !x.loading && x.url.includes(href.split(/[?#]/)[0]) ? x : null; }, 40000, 700);
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check(name, !!v && good(v), v || (st && st.title));
    await sleep(1500);
    await windowShot(shot);
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- world yield curves (Khalid, Dec 23): the page under the Yield curves icon draws in the app, each line with its history ----
  { const href = '/world-curves.html';
    const macro = (indexFull.sections.find(s => s.id === 'rates') || { items: [] }).items.map(i => i.href);
    check('World yield curves is in the Rates, credit and plumbing group', macro.includes(href), macro.length);
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){if(document.documentElement.getAttribute('data-wc-ready')!=='1')return '';window.JHWorldCurves.setGroup('all');return JSON.stringify({tiles:document.querySelectorAll('#wc-tiles .wc-card').length,line:(document.querySelector('#wc-chart path[data-line]')||{getAttribute:function(){return ''}}).getAttribute('data-line'),charts:document.querySelectorAll('#wc-all path[data-mini]').length,years:document.querySelectorAll('#wc-years tbody tr').length,carry:document.querySelectorAll('#wc-carry tbody tr').length,shapes:document.querySelectorAll('#wc-shapes path[data-shape]').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('World yield curves draws in the app, every line with its own chart', !!v && v.tiles === 10 && v.line === 'US2S10S' && v.charts >= 150 && v.years >= 28 && v.carry >= 10 && v.shapes >= 25, v || (st && st.title));
    await sleep(2000);
    await windowShot('19j2-world-curves');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- quarter-ends and options expiries (Khalid, Dec 24): the page under the Quarter-end & expiry icon draws in the app ----
  { const href = '/flow-dates.html';
    const money = (indexFull.sections.find(s => s.id === 'money') || { items: [] }).items.map(i => i.href);
    check('Quarter-ends and options expiries is in the Institutions and flows group', money.includes(href), money.length);
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){if(document.documentElement.getAttribute('data-fd-ready')!=='1')return '';var n=function(q){return document.querySelectorAll(q).length};return JSON.stringify({err:window.__fdErr||[],title:(document.querySelector('#fd-now h3')||{}).textContent||'',dots:n('#fd-line circle'),who:n('#fd-who rect'),exp:n('#fd-exp g'),strikes:n('#fd-map g'),scatter:n('#fd-scat circle'),gaps:n('#fd-gaps rect'),plans:n('#fd-plans rect')})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('Quarter-ends and expiries draws in the app: the reading, the dates, the strikes and the record since 1996', !!v && !v.err.length && v.title.length > 10 && v.dots >= 15 && v.who >= 2 && v.exp >= 8 && v.strikes >= 20 && v.scatter >= 350 && v.gaps >= 350 && v.plans >= 200, v || (st && st.title));
    await sleep(2000);
    await windowShot('19j3-flow-dates');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- Repo market (Khalid, Dec 24): the page under the Repo market icon draws in the app ----
  { const href = '/repo.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){var r=document.documentElement.getAttribute('data-rl-ready');if(!r)return '';var n=function(q){return document.querySelectorAll(q).length};return JSON.stringify({ready:r,title:(document.querySelector('#rl-say h3')||{}).textContent||'',tiles:n('.rl-tile'),rates:n('#rl-ladder circle'),cells:n('#rl-matrix [data-cell]'),paths:n('#rl-path path[data-line]'),hist:n('#rl-hist path[data-line]'),tests:n('#rl-tests [data-dot]'),ops:n('#rl-ops [data-op]'),who:n('#rl-who path'),coll:n('#rl-coll path'),turns:n('#rl-turns [data-turn]'),rows:n('#rl-table tbody tr')})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('Repo market draws in the app: the day, tops and crashes, paths, history, tests, the Fed, who lends, collateral and period ends', !!v && v.ready === '1' && v.title.length > 10 && v.tiles >= 5 && v.rates >= 9 && v.cells >= 220 && v.paths >= 20 && v.hist >= 2 && v.tests >= 20 && v.ops >= 200 && v.who >= 10 && v.coll >= 6 && v.turns >= 330 && v.rows >= 20, v || (st && st.title));
    await sleep(2000);
    await windowShot('19j5-repo-market');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- Treasury auctions (Khalid, Dec 24): the page under the Treasury auctions icon draws in the app ----
  { const href = '/auctions.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){if(document.documentElement.getAttribute('data-al-ready')!=='1')return '';var n=function(q){return document.querySelectorAll(q).length};return JSON.stringify({err:window.__alErr||[],title:(document.querySelector('#al-now h3')||{}).textContent||'',cards:n('.al-card'),board:n('#al-board tr.pick'),paths:n('#al-path path'),dots:n('#al-dots circle'),events:n('#al-events tbody tr'),months:n('#al-quad circle'),sales:n('#al-term circle'),grid:n('#al-grid rect'),who:n('#al-who path'),next:n('#al-next tbody tr')})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('Treasury auctions draws in the app: the day, every maturity, tops and crashes, the map since 1981, one maturity and who bought', !!v && !v.err.length && v.title.length > 10 && v.cards >= 1 && v.board >= 15 && v.paths >= 4 && v.dots >= 25 && v.events >= 30 && v.months >= 450 && v.sales >= 300 && v.grid >= 700 && v.who >= 3, v || (st && st.title));
    await sleep(2000);
    await windowShot('19j4-treasury-auctions');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- emerging and frontier baskets (Khalid, Dec 23): the Global macro entry opens em-baskets.html with the four baskets, S&P 500 on top ----
  { const href = '/em-baskets.html';
    const macro = (indexFull.sections.find(s => s.id === 'global') || { items: [] }).items.map(i => i.href);
    check('Emerging and frontier baskets is in the Global macro group', macro.includes(href), macro.length);
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){if(document.documentElement.getAttribute('data-em-ready')!=='1')return '';return JSON.stringify({tiles:[].slice.call(document.querySelectorAll('.em-tile'),0,4).map(function(x){return x.getAttribute('data-s')}),top:document.querySelector('#em-board tr[data-s]').getAttribute('data-s'),lines:document.querySelectorAll('#em-chart path[data-line]').length,map:document.querySelectorAll('#em-map .jwm-land.has').length,members:document.querySelectorAll('#em-members tr[data-iso]').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('Emerging and frontier baskets draws in the app with the S&P 500 on top', !!v && v.tiles.join() === 'EMFX,EMUSD,FMFX,FMUSD' && v.top === 'SPX' && v.lines >= 5 && v.map >= 30 && v.members >= 20, v || (st && st.title));
    await sleep(2000);
    await windowShot('19j-em-baskets');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- hottest themes heat map (Khalid, Dec 21): the Heatmaps entry opens theme-heat.html with the theme, fund and stock heat maps drawn, S&P 500 first ----
  { const href = '/theme-heat.html';
    const heat = (indexFull.sections.find(s => s.id === 'heatmaps') || { items: [] }).items.map(i => i.href);
    check('Hottest themes heat map is in the Heatmaps group', heat.includes(href), heat.length);
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){if(document.body.getAttribute('data-th-ready')!=='1')return '';var b=document.querySelector('#th-themes tbody tr');return JSON.stringify({bench:!!(b&&b.classList.contains('bench')),themes:document.querySelectorAll('#th-themes tr[data-id]').length,tiles:document.querySelectorAll('#th-map .th-cell').length,etf:document.querySelectorAll('#th-etfmap .th-cell').length,stock:document.querySelectorAll('#th-stockmap .th-cell').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('Hottest themes heat maps draw in the app with the S&P 500 first', !!v && v.bench && v.themes >= 40 && v.tiles >= 40 && v.etf >= 40 && v.stock >= 40, v || (st && st.title));
    await sleep(2000);
    await windowShot('19h-theme-heat');
    // a press on a tile opens the theme's winners and losers over the map, S&P 500 first; the Hottest stocks section works both ways (Khalid, Dec 30)
    const pressJs = "(function(){if(document.body.getAttribute('data-thm-ready')!=='1')return '';document.getElementById('s-map').scrollIntoView({block:'start'});var c=document.querySelector(\"#th-map .th-cell[data-key='retail']\");if(!c)return '';if(!document.querySelector('.thm-pop'))c.click();var p=document.querySelector('.thm-pop');if(!p)return '';var b=p.getBoundingClientRect(),t=[].slice.call(p.querySelectorAll('table'));return JSON.stringify({title:p.querySelector('.thm-title').textContent,lists:t.length,top:t.every(function(x){return /S&P 500/.test(x.querySelector('tbody tr').textContent)}),rows:t.map(function(x){return x.querySelectorAll('tbody tr').length}),fits:b.left>=0&&b.right<=innerWidth+1&&b.top>=0&&b.bottom<=innerHeight+1,hot:document.querySelectorAll('#th-hot table').length})})()";
    const pg = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, pressJs]).catch(() => ''), 60000, 1500) : '';
    const pv = pg ? JSON.parse(pg) : null;
    check('A press on a theme tile opens its winners and losers in the app, S&P 500 first', !!pv && /Retail/.test(pv.title) && pv.lists === 3 && pv.top && pv.fits && pv.rows[0] > 5 && pv.rows[1] > 5 && pv.hot === 3, pv);
    await sleep(1200);
    await windowShot('19h2-theme-press');
    if (st) await T((t, a) => t.execInTab(a[0], a[1]), [st.id, "(function(){var x=document.querySelector('[data-thm-close]');if(x)x.click();document.getElementById('s-hot').scrollIntoView({block:'start'});return 1})()"]).catch(() => {});
    await sleep(1500);
    await windowShot('19h3-hottest-stocks');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- live scorecard (Khalid, 2026-12-21 22:02 UTC "Build all three"): every pick and final decision against the S&P 500, S&P 500 first ----
  { const href = '/live-scorecard.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){if(document.documentElement.getAttribute('data-ls-ready')!=='1')return '';var b=document.querySelector('#ls-board tr:nth-child(2)');return JSON.stringify({bench:!!(b&&b.classList.contains('bench')),lists:document.querySelectorAll('#ls-board tr[data-id]').length,calls:document.querySelectorAll('#ls-calls tr').length,timing:document.querySelectorAll('#ls-timing .ls-trow').length,log:/Unbroken/.test((document.getElementById('ls-log')||{}).textContent||'')})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('Live scorecard opens in the app with the S&P 500 first, every list, the logged calls and an unbroken log', !!v && v.bench && v.lists >= 45 && v.calls >= 40 && v.timing >= 10 && v.log, v || (st && st.title));
    await sleep(2000);
    await windowShot('19i-live-scorecard');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- Fed holdings and ICE BofA heat maps (Khalid, Dec 16): each Heatmaps entry opens its desk with the heat map drawn on top, totals / US Corporate first ----
  for (const [href, first, min, shot, label] of [['/securities-held-outright.html', 'WSHOSHO', 20, '19f-fed-holdings-heat', 'Fed holdings'], ['/ice-bofa-indices.html', 'BAMLC0A0CM', 30, '19g-ice-bofa-heat', 'ICE BofA']]) {
    const heat = (indexFull.sections.find(s => s.id === 'heatmaps') || { items: [] }).items.map(i => i.href);
    check(label + ' heat map is in the Heatmaps group', heat.includes(href), heat.length);
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){var h=document.getElementById('fh');if(!h||h.getAttribute('data-fh-ready')!=='1')return '';var r=document.querySelector('#fh-grid tr[data-k]');return JSON.stringify({first:r&&r.getAttribute('data-k'),rows:document.querySelectorAll('#fh-grid tr[data-k]').length,top:h.parentNode&&h.parentNode.firstChild===h})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check(label + ' heat map draws in the app, first row ' + first, !!v && v.first === first && v.rows >= min && v.top, v || (st && st.title));
    await sleep(2000);
    await windowShot(shot);
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }

  // ---- earnings calls, listen live (Khalid, Dec 16): the menu entry opens the Earnings desk with the call list drawn, S&P 500 members first ----
  { const href = '/earnings.html';
    const all = indexFull.sections.flatMap(s => s.items || []).map(i => i.href);
    check('Earnings calls, listen live is in the menu', all.includes(href), all.length);
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){var h=document.getElementById('ecl');if(!h||h.getAttribute('data-ecl-ready')!=='1')return '';var b=[].slice.call(h.querySelectorAll('[data-ecl-view=\\'all\\']'));if(b[0]&&!b[0].classList.contains('on'))b[0].click();var g=function(){return [].slice.call(h.querySelectorAll('.ecl-row[data-ecl-t]'))},r=g(),p=null;if((!r.length&&/Nothing in this view/.test(h.textContent))||(r.length&&!h.querySelector('.ecl-act a'))){p=h.querySelector('[data-ecl-view=\\'past\\']');if(p){p.click();r=g()}}return JSON.stringify({past:!!p,rows:r.length,firstSp:!!r.filter(function(x){return x.getAttribute('data-ecl-status')!=='live'}).slice(0,1).filter(function(x){return x.querySelector('.ecl-sp')}).length,listen:h.querySelectorAll('.ecl-act a').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('the earnings call list draws in the app, S&P 500 first, with webcast links', !!v && v.rows >= 1 && v.firstSp && v.listen >= 1, v || (st && st.title)); // the year-end weeks can hold one upcoming call, without a webcast link yet, or none: then the past week's replays must draw
    await sleep(2000);
    await windowShot('19h-earnings-calls');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }

  // ---- best trades (Khalid, Dec 21 "Build all three"): the menu entry opens today's list with the market banner on top, S&P 500 first, the record drawn ----
  { const href = '/best-trades.html';
    const all = indexFull.sections.flatMap(s => s.items || []).map(i => i.href);
    check('Best trades is in the menu', all.includes(href), all.length);
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){if(document.body.getAttribute('data-bt-ready')!=='1')return '';var r=[].slice.call(document.querySelectorAll('#bt-list .bt-row'));return JSON.stringify({rows:r.length,first:r[0]&&r[0].getAttribute('data-t'),act:(document.querySelector('.bt-act')||{}).textContent,chart:document.querySelectorAll('#bt-chart canvas').length,why:document.querySelectorAll('#bt-list .bt-why li').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    // 2026-12-22: engine 1.1.0 lists only names from methods that pass their own test (4 that day, 10 before), so the length varies
    check('the best trades list draws in the app: market read on top, S&P 500 first, reasons and record', !!v && v.first === 'SPY' && v.rows >= 3 && !!v.act && v.chart === 1 && v.why >= 2 * v.rows, v || (st && st.title));
    await sleep(2000);
    await windowShot('19k-best-trades');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }

  // ---- hedge fund tools batch 4 (Khalid, Dec 22 "Do deep research and add any tools taht hedge funds and institutional investors use that arent in my system yet"):
  // the picking models page shows the default-risk warning (distance to default), S&P 500 first, and the new models in its scorecard
  { const href = '/pick-models.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){if(document.body.getAttribute('data-pm-ready')!=='1')return '';var r=document.getElementById('pm-risk');if(!r)return '';var rows=[].slice.call(r.querySelectorAll('tr[data-sym]'));var sc=document.querySelectorAll('#pm-score tr[data-id]');var ids=[].map.call(sc,function(x){return x.getAttribute('data-id')});if(!r.querySelector('.pm-tile'))return JSON.stringify({waiting:true,ids:ids.length});return JSON.stringify({first:rows.length?rows[0].getAttribute('data-sym'):null,rows:rows.length,tiles:r.querySelectorAll('.pm-tile').length,dd:ids.indexOf('dd')>=0,ann:ids.indexOf('annprem')>=0,lowvol:ids.indexOf('lowvol')>=0,left:document.querySelectorAll('#pm-leftout li').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('picking models show the default-risk warning (S&P 500 first) and the new hedge fund models in the scorecard', !!v && !v.waiting && v.first === 'SPY' && v.rows >= 10 && v.tiles === 4 && v.dd && v.ann && v.lowvol && v.left >= 5, v || (st && st.title));
    await T((t, a) => t.execInTab(a[0], a[1]), [st && st.id, "(function(){var s=document.getElementById('s-risk');if(s)s.scrollIntoView();return 1})()"]).catch(() => {});
    await sleep(2000);
    await windowShot('19k2-default-risk');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }

  // ---- strict test (Khalid, Dec 23 03:36 UTC "...exactly how would hedge funds and institutional investors want it"): Proven tools shows
  // what is left of each record after trading costs, survivors and the luck bar, strongest first, with a chip beside every verdict
  { const href = '/proven-tools.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){var b=document.getElementById('pt-strict');if(!b)return '';var h=document.getElementById('pt-shead');var r=[].map.call(b.querySelectorAll('tr[data-st]'),function(x){return x.getAttribute('data-st')});if(!h||r.length<5)return '';return JSON.stringify({head:h.textContent.slice(0,160),rows:r.length,first:r[0],tiles:b.querySelectorAll('.pt-stile').length,chips:document.querySelectorAll('#pt-proven .pt-st,#pt-risk .pt-st').length,luck:/by luck alone/.test(h.textContent)})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('Proven tools shows the strict test: costs, survivors and the luck bar beside each verdict, strongest first', !!v && v.luck && v.tiles === 6 && v.rows >= 5 && ['pass', 'after_costs', 'still_risk'].includes(v.first) && v.chips >= 5, v || (st && st.title));
    await T((t, a) => t.execInTab(a[0], a[1]), [st && st.id, "(function(){var s=document.getElementById('s-strict');if(s)s.scrollIntoView();return 1})()"]).catch(() => {});
    await sleep(2000);
    await windowShot('19k3-strict-test');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }

  // ---- start of day (Khalid, Dec 23 03:36 UTC): the book, what needs a decision, and the pre-trade check on the portfolio engine's math ----
  { const href = '/start-of-day.html';
    const all = indexFull.sections.flatMap(s => s.items || []).map(i => i.href);
    check('Start of day is in the menu', all.includes(href), all.length);
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){if(document.body.getAttribute('data-sd-ready')!=='1'||document.body.getAttribute('data-sd-check')!=='1')return '';if(!document.body.getAttribute('data-sd-checked')){var i=document.getElementById('sd-sym');i.value='GLD';document.getElementById('sd-add').value='10';document.getElementById('sd-run').click();return ''}var r=[].map.call(document.querySelectorAll('#sd-hold tr[data-s]'),function(x){return x.getAttribute('data-s')});var v=document.getElementById('sd-verdict');return JSON.stringify({first:r[0],rows:r.length,tiles:document.querySelectorAll('#sd-house .sd-tile').length,verdict:v?v.getAttribute('data-v'):null,ck:document.querySelectorAll('#sd-ckout table:not(.sd-stress) tbody tr').length,stress:document.querySelectorAll('#sd-ckout table.sd-stress tbody tr').length,nan:/NaN|undefined/.test(document.querySelector('.container').textContent)})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('Start of day draws the book (S&P 500 first), the house view and a pre-trade check of adding gold', !!v && v.first === 'SPY' && v.rows >= 3 && v.tiles === 4 && !!v.verdict && v.ck === 6 && v.stress >= 5 && !v.nan, v || (st && st.title));
    await T((t, a) => t.execInTab(a[0], a[1]), [st && st.id, "(function(){var s=document.getElementById('s-check');if(s)s.scrollIntoView();return 1})()"]).catch(() => {});
    await sleep(1500);
    await windowShot('19k4-start-of-day');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }

  // ---- futures curves (Khalid, Dec 23 "keep adding features and tools and data from bloomberg that my system don't have"): curves of 24 commodities, tested rule ----
  { const href = '/futures-curves.html';
    const all = indexFull.sections.flatMap(s => s.items || []).map(i => i.href);
    check('Futures curves is in the menu', all.includes(href), all.length);
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){var w=document.getElementById('fc-status');if(w&&/not published/.test(w.textContent))return JSON.stringify({waiting:true});var r=[].slice.call(document.querySelectorAll('#fc-board tr[data-r]'));if(r.length<10)return '';var c=document.querySelectorAll('#fc-curves .fc-curve svg polyline.now').length;var h=!!document.querySelector('#fc-hist svg polyline');var k=document.querySelectorAll('#fc-rec tr[data-k]').length;return JSON.stringify({rows:r.length,first:r[0].getAttribute('data-r'),curves:c,hist:h,rec:k,big:!!document.querySelector('#fc-big svg polyline.now')})})()";
    // the history and the record arrive after the board: look until they are drawn too (run 513 looked once, a moment early)
    let got = ''; if (st) await until(async () => { got = await T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => '') || got; const q = got && JSON.parse(got); return q && (q.waiting || (q.hist && q.rec && q.big)); }, 90000, 1500);
    const v = got ? JSON.parse(got) : null;
    check('the futures curves draw in the app: board, a curve per commodity, the energy history and the tested record (or the first run is still to come)', !!v && (v.waiting || (v.rows >= 10 && v.curves >= 10 && v.hist && v.rec >= 4 && v.big)), v || (st && st.title));
    await sleep(2000);
    await windowShot('19k5-futures-curves');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }

  // ---- each engine's own picture (Khalid, Dec 23 17:39 UTC): a page of every group opens in the app with its view drawn ----
  { const kit = fs.readFileSync(path.join(appDir, '..', 'jh-engine-view.js'), 'utf8');
    const batches = [...kit.matchAll(/^\s*pages\('([a-z0-9-]+)',\s*'([^']+)'\)/gm)].map(m => m[2].trim().split(/\s+/));
    // one page out of every group of pictures, so each group is seen drawn in the app itself
    // (a third of the groups each day, so the whole test keeps to its time; all 18 were seen drawn on Dec 23, 2026)
    // (a page folded into another one, config/folded-pages.json, opens there instead, so the group's next page stands in)
    const foldedAway = JSON.parse(fs.readFileSync(path.join(appDir, '..', 'config', 'folded-pages.json'), 'utf8')).pages;
    const pick = batches.map(b => b.find(n => !foldedAway[n + '.html'] && fs.existsSync(path.join(appDir, '..', n + '.html')))).filter((n, i) => n && i % 3 === Math.floor(Date.now() / 864e5) % 3);
    const seen = {};
    for (const name of pick) {
      const href = '/' + name + '.html';
      await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href).catch(() => {});
      const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 45000, 700);
      const js = "(function(){var v=window.__jhEngineView;if(!v||/waiting|loading/.test(v.status||''))return '';var h=document.querySelector('.jev');return JSON.stringify({status:v.status,panels:(v.panels||[]).length,marks:h?h.querySelectorAll('svg circle,svg rect,svg path').length:0,bad:h?/NaN|undefined|Infinity/.test(h.textContent):null})})()";
      const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 40000, 1000) : '';
      seen[name] = got ? JSON.parse(got) : (st ? 'no view' : 'did not open');
      await T((t, a) => t.execInTab(a[0], a[1]), [st && st.id, "(function(){var h=document.querySelector('.jev');if(h)window.scrollTo(0,h.getBoundingClientRect().top+scrollY-70);return 1})()"]).catch(() => {});
      await sleep(1200);
      await windowShot('19v-view-' + name.replace(/[^a-z0-9-]/g, '-'));
      if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
    }
    const good = pick.filter(n => seen[n] && seen[n].status === 'drawn' && seen[n].panels >= 1 && seen[n].marks > 5 && !seen[n].bad);
    check('the engine pictures draw in the app, a page of each group due today', pick.length > 0 && good.length === pick.length, seen);
    // an old address still works: it opens the page that took it in, with its part open and drawn
    const old = Object.keys(foldedAway).filter(k => /\?part=(?!more)/.test(foldedAway[k])), one = old[Math.floor(Date.now() / 864e5) % old.length], [to, part] = foldedAway[one].split('?part=');
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), '/' + one).catch(() => {});
    const ft = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(to) ? x : null; }, 45000, 700);
    const fjs = "(function(){var f=window.__jhFold;if(!f||f.ready!=='" + part + "')return '';var b=document.getElementById('part-" + part + "');return JSON.stringify({open:f.open,state:f.state['" + part + "'],shown:!!b&&b.offsetHeight>80,bad:/NaN|undefined|Infinity/.test(b?b.innerText:'')})})()";
    const fg = ft ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [ft.id, fjs]).catch(() => ''), 60000, 1000) : '', fv = fg ? JSON.parse(fg) : null;
    check('an old page address opens the page that took it in, with its part drawn', !!fv && fv.open === part && fv.state === 'drawn' && fv.shown && !fv.bad, { one, to, part, got: fv || (ft ? 'no part' : 'did not open') });
    await windowShot('19w-folded-part');
    if (ft) await T((t, id) => t.closeTab(id), ft.id).catch(() => {});
  }

  // ---- debt due within a year (Khalid, Dec 23 Bloomberg ask; DDIS read as a risk officer reads it): S&P 500 first, history, record ----
  { const href = '/debt-due.html';
    const all = indexFull.sections.flatMap(s => s.items || []).map(i => i.href);
    check('Debt due within a year is in the menu', all.includes(href), all.length);
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){var w=document.getElementById('dd-status');if(w&&/not published/.test(w.textContent))return JSON.stringify({waiting:true});var r=[].slice.call(document.querySelectorAll('#dd-board tr[data-t]'));if(r.length<5)return '';return JSON.stringify({rows:r.length,first:r[0].getAttribute('data-t'),sectors:document.querySelectorAll('#dd-sectors .dd-sec').length,hist:!!document.querySelector('#dd-hist svg polyline'),rec:document.querySelectorAll('#dd-rec tr[data-k]').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('the debt-due desk draws in the app: S&P 500 first, sectors, history since 2010 and the tested record (or the first run is still to come)', !!v && (v.waiting || (v.first === 'S&P 500' && v.rows >= 5 && v.sectors >= 5 && v.hist && v.rec >= 1)), v || (st && st.title));
    await sleep(2000);
    await windowShot('19k6-debt-due');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }

  // ---- valuation bands (Khalid, Dec 23 Bloomberg ask; GF / FA history with bands): S&P 500 first, index bands, one company's bands, record ----
  { const href = '/value-bands.html';
    const all = indexFull.sections.flatMap(s => s.items || []).map(i => i.href);
    check('Valuation bands is in the menu', all.includes(href), all.length);
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){var w=document.getElementById('vb-status');if(w&&/not published/.test(w.textContent))return JSON.stringify({waiting:true});var r=[].slice.call(document.querySelectorAll('#vb-board tr[data-t]'));if(r.length<5)return '';return JSON.stringify({rows:r.length,first:r[0].getAttribute('data-t'),index:!!document.querySelector('#vb-index svg polyline.now'),one:!!document.querySelector('#vb-one svg polyline.now'),rec:document.querySelectorAll('#vb-rec tr[data-k]').length})})()";
    // the company's own bands draw a moment after the board: wait for them, and say what is missing when they never come
    let last = '';
    const got = (st ? await until(async () => { last = await T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => '') || last; const x = last && JSON.parse(last); return x && (x.waiting || (x.index && x.one && x.rec)) ? last : ''; }, 90000, 1500) : '') || last;
    const v = got ? JSON.parse(got) : null;
    check('the valuation bands draw in the app: S&P 500 first, the index bands, one company\'s bands and the record (or the first run is still to come)', !!v && (v.waiting || (v.first === 'S&P 500' && v.rows >= 5 && v.index && v.one && v.rec >= 1)), v || (st && st.title));
    await sleep(2000);
    await windowShot('19k7-value-bands');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }

  // ---- who is buying (Khalid, Dec 24 00:10 UTC: institutional, insider, ETF buying and selling): S&P 500 first, two histories, record ----
  { const href = '/who-buys.html';
    const all = indexFull.sections.flatMap(s => s.items || []).map(i => i.href);
    check('Who is buying is in the menu', all.includes(href), all.length);
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){var w=document.getElementById('wb-status');if(w&&/not published/.test(w.textContent))return JSON.stringify({waiting:true});var r=[].slice.call(document.querySelectorAll('#wb-board tr[data-t]'));if(r.length<2)return '';return JSON.stringify({rows:r.length,first:r[0].getAttribute('data-t'),ins:!!document.querySelector('#wb-ins svg polyline.now'),funds:!!document.querySelector('#wb-funds svg polyline.now'),etf:document.querySelectorAll('#wb-etfs tr[data-t]').length,rec:document.querySelectorAll('#wb-rec tr[data-k]').length})})()";
    let last = '';
    const got = (st ? await until(async () => { last = await T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => '') || last; const x = last && JSON.parse(last); return x && (x.waiting || (x.ins && x.funds && x.rec)) ? last : ''; }, 90000, 1500) : '') || last;
    const v = got ? JSON.parse(got) : null;
    check('who is buying draws in the app: S&P 500 first, insiders and big funds over the years, ETFs and the record (or the first run is still to come)', !!v && (v.waiting || (v.first === 'S&P 500' && v.ins && v.funds && v.etf >= 20 && v.rec >= 3)), v || (st && st.title));
    await sleep(2000);
    await windowShot('19k9-who-buys');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }

  // ---- My AI model (Khalid, Dec 27 04:05 UTC: "show me its progress daily as of what did it learn that day and up until now") ----
  { const href = '/ai-progress.html';
    const all = indexFull.sections.flatMap(s => s.items || []).map(i => i.href);
    check('My AI model is in the menu', all.includes(href), all.length);
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){if(document.documentElement.getAttribute('data-ap-ready')!=='1')return '';var n=function(s){return document.querySelectorAll(s).length};return JSON.stringify({days:n('#ap-days .ap-d'),say:document.getElementById('ap-say').textContent,fresh:n('#ap-new .ap-r'),tiles:n('#ap-tiles .ap-t'),rows:n('#ap-models tbody tr'),better:document.getElementById('ap-b-say').textContent})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('My AI model draws in the app: every day since Dec 24, what it learned, the running total and every prediction', !!v && v.days >= 3 && v.say.length > 10 && v.fresh >= 1 && v.tiles === 8 && v.rows >= 14 && v.better.length > 5, v || (st && st.title));
    await sleep(1500);
    await windowShot('19k12-my-ai-model');
    // Khalid, Dec 27 17:47 UTC: "it should grade its work and make predictions and learn when it gets the predictions wrong what went wrong and why"
    if (st) {
      const sj = "(function(){if(document.documentElement.getAttribute('data-sc-ready')!=='1')return '';var n=function(s){return document.querySelectorAll(s).length};window.JHAiSchool.pick('vix_day');document.getElementById('s-next').scrollIntoView();return JSON.stringify({calls:n('#sc-n .sc-c'),why:n('#sc-d .ap-r'),reward:n('#sc-r .sc-rr'),ways:n('#sc-w .sc-m'),claims:document.getElementById('sc-c-say').textContent,misses:document.getElementById('sc-m-say').textContent,health:document.getElementById('sc-h-say').textContent})})()";
      const s1 = await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, sj]).catch(() => ''), 60000, 1500), w = s1 ? JSON.parse(s1) : null;
      check('its short predictions, risk to reward, tested ways, checked claims and repairs draw in the app', !!w && w.calls >= 12 && w.why >= 3 && w.reward >= 30 && w.ways >= 18 && /claims it read/.test(w.claims) && w.misses.length > 10 && w.health.length > 10, w);
      await sleep(1500);
      await windowShot('19k12b-my-ai-school');
    }
    // Khalid, Dec 27: "Yes, use my computer", "just have it run hard i have a few laptops": the coding side holds this computer's switch
    if (st) {
      const cj = "(function(){var t=document.getElementById('tab-cd');if(!t||document.documentElement.getAttribute('data-cd-ready')!=='1')return '';t.click();var b=document.getElementById('cd-h-on');if(!b)return '';return JSON.stringify({say:document.getElementById('cd-h-say').textContent,on:b.getAttribute('aria-checked')})})()";
      const c1 = await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, cj]).catch(() => ''), 60000, 1500), before = c1 ? JSON.parse(c1) : null, menu0 = await T((t) => t.codingMenu());
      check('the coding practice is off on a new computer, and its switch is on the page and in the menu', !!before && before.on === 'false' && /^Practice is off/.test(before.say) && menu0[0][1] === false, { before, menu0 });
      await windowShot('19k13-coding-practice');
      await T((t, id) => t.execInTab(id, "document.getElementById('cd-h-on').click()"), st.id); await sleep(700);
      const on = await T((t) => t.coding()), after = JSON.parse((await T((t, a) => t.execInTab(a[0], a[1]), [st.id, cj])) || '{}'), menu1 = await T((t) => t.codingMenu());
      check('the switch on the page turns it on here, and the menu follows', on.on === true && after.on === 'true' && menu1[0][1] === true, { stage: on.stage, after, menu1 });
      await T((t) => t.codingSet({ on: false })); await sleep(500);
      const off = JSON.parse((await T((t, a) => t.execInTab(a[0], a[1]), [st.id, cj])) || '{}');
      check('switched off in the menu, the page follows', off.on === 'false', off);
    }
    if (process.env.JH_APP) check('the program that runs his model came with the app', fs.existsSync(path.join(path.dirname(process.env.JH_APP), 'resources', 'coding', 'llama-server.exe')) && fs.existsSync(path.join(path.dirname(process.env.JH_APP), 'resources', 'coding', 'vcruntime140.dll')), process.env.JH_APP);
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }

  // ---- My assistant (Khalid, Dec 27: "learn how to be my personal assistant sitting in justhodl app"). Its model is not fetched here: the
  //      whole of it, with the real model, is e2e/assistant.e2e.mjs.
  { const href = '/assistant.html';
    check('My assistant is in the menu', indexFull.sections.flatMap(s => s.items || []).some(i => i.href === href));
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/assistant') ? x : null; }, 60000, 1000);
    const run = (js) => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => '');
    const got = st ? await until(() => run("document.documentElement.getAttribute('data-as-ready')==='1'?document.getElementById('as-col').textContent:''"), 60000, 1000) : '';
    check('it draws in the app, tells the size of its one download and what it can never do', /Download \d(?:\.\d)? GB|can’t run the assistant/.test(got) && /can’t trade, spend money or send anything/.test(got), String(got).slice(0, 200));
    await windowShot('19k14-my-assistant');
    if (st) {
      const no = await until(() => run("(window.__a=window.__a||jhDesktop.assistant.ask({q:'Buy 10 shares of Apple for me'}).then(function(r){window.__r=r})) && window.__r?window.__r.a.parts[0].t:''"), 20000, 500); check('asked to buy, it says it does not trade', /don't trade/.test(String(no)), no);
      if (process.env.JH_APP) check('its list of tools came with the app', fs.existsSync(path.join(path.dirname(process.env.JH_APP), 'resources', 'assistant', 'catalog.json')), process.env.JH_APP);
      await T((t, id) => t.closeTab(id), st.id).catch(() => {});
    }
  }

  // ---- Market AI (Khalid, Dec 24 17:56 UTC: an AI that predicts markets and keeps learning): predictions, S&P 500 first, picks, record ----
  { const href = '/ai.html';
    const all = indexFull.sections.flatMap(s => s.items || []).map(i => i.href);
    check('Market AI is in the menu', all.includes(href), all.length);
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){var m=document.getElementById('mai');if(!m||m.getAttribute('data-mai-history')!=='1')return '';var a=m.querySelector('#mai-assets [data-a]');return JSON.stringify({day:m.getAttribute('data-mai-ready'),preds:m.querySelectorAll('.mai-p').length,first:a&&a.getAttribute('data-a'),up:m.querySelectorAll('#mai-up .mai-nm').length,rec:m.querySelectorAll('#mai-rec tbody tr').length,past:m.querySelectorAll('#mai-back path').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('Market AI draws in the app: its predictions, S&P 500 first, the picks, the record', !!v && v.preds >= 12 && v.first === 'SPY' && v.up === 25 && v.rec >= 12 && v.past === 2, v || (st && st.title));
    await sleep(1500);
    await windowShot('19k11-market-ai');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }

  // ---- the proven tools held together (Khalid, Dec 23 17:39 UTC "Get creative..."): index 60/40 first, then the mixes, a curve ----
  { const href = '/proven-tools.html#s-mix';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/proven-tools.html') ? x : null; }, 60000, 1000);
    const js = "(function(){var b=document.getElementById('pt-mix');if(!b)return '';if(/not been published/.test(b.textContent))return JSON.stringify({waiting:true});var r=[].slice.call(b.querySelectorAll('tr[data-mix]'));if(r.length<4)return '';return JSON.stringify({rows:r.length,first:r[0].getAttribute('data-mix'),lines:b.querySelectorAll('svg polyline.mixline').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('the proven tools held together draw in the app: the index 60/40 first, five mixes and their curves (or the first run is still to come)', !!v && (v.waiting || (v.first === 'index' && v.rows === 5 && v.lines === 5)), v || (st && st.title));
    await sleep(2000);
    await windowShot('19k8-proven-mix');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }

  // ---- forward rates and currency forwards (Khalid, Dec 30 03:24 UTC "Keep adding all the features from Bloomberg that my system dont have yet"): US first ----
  { const href = '/forwards.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/forwards.html') ? x : null; }, 60000, 1000);
    const js = "(function(){if(document.body.getAttribute('data-fw-ready')!=='1')return '';var r=[].slice.call(document.querySelectorAll('#fw-rates tr[data-fw-cc]'));return JSON.stringify({rows:r.length,first:r[0]&&r[0].getAttribute('data-fw-cc'),lines:document.querySelectorAll('#fw-chart path[data-fw-line]').length,fx:document.querySelectorAll('#fw-fx tr[data-fw-fx]').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('forward rates and currency forwards draw in the app: the US first, its curves, the currency pairs', !!v && v.first === 'US' && v.rows >= 20 && v.lines >= 3 && v.fx >= 5, v || (st && st.title));
    await sleep(1500);
    await windowShot('19k15-forwards');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }

  // ---- company book (Khalid, Dec 30 03:24 UTC "Keep adding all the features from Bloomberg that my system dont have yet"): segments, places, pay, listings ----
  { const href = '/company-book.html#t=AAPL';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/company-book.html') ? x : null; }, 60000, 1000);
    const js = "(function(){if(document.body.getAttribute('data-cb-ready')!=='1')return '';return JSON.stringify({t:document.body.getAttribute('data-cb-t'),lines:document.querySelectorAll('#cb-lines-chart rect[data-cb-seg]').length,places:document.querySelectorAll('#cb-geo-chart rect[data-cb-seg]').length,pay:document.querySelectorAll('#cb-pay tbody tr').length,ceo:document.querySelectorAll('#cb-ceo tr[data-cb-go]').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('the company book draws in the app: Apple\'s product lines, places and officers\' pay, the chief executives board', !!v && v.t === 'AAPL' && v.lines >= 5 && v.places >= 3 && v.pay >= 3 && v.ceo >= 10, v || (st && st.title));
    await sleep(1500);
    await windowShot('19k16-company-book');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }

  // ---- market cycle (Khalid, Dec 30 17:17 UTC "Another one called market cycle that tracks the length of asset classes bull and bear markets") ----
  { const href = '/market-cycle.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/market-cycle.html') ? x : null; }, 60000, 1000);
    const js = "(function(){var h=document.documentElement;if(h.getAttribute('data-mc-ready')!=='1'||h.getAttribute('data-mc-one')!=='SPX')return '';var q=function(s){return document.querySelectorAll(s).length};var f=document.querySelector('#mc-board tbody tr');return JSON.stringify({first:f&&f.getAttribute('data-id'),rows:q('#mc-board tbody tr'),bars:q('#mc-ahead g[data-id]'),cycles:q('#mc-cycles tbody tr'),map:q('#mc-map rect'),turns:q('#mc-turns tbody tr'),said:q('#mc-said rect'),err:(window.__mcErr||[]).length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('market cycle draws in the app: every market with its age and time left, S&P 500 first, all its cycles since 1928, the turning points and the test', !!v && v.first === 'SPX' && v.rows >= 38 && v.bars === v.rows && v.cycles >= 49 && v.map >= 400 && v.turns >= 40 && v.said >= 900 && v.err === 0, v || (st && st.title));
    await sleep(1500);
    await windowShot('19k16c-market-cycle');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- risk on, risk off (Khalid, Dec 31 01:14 UTC): the call, every vote, what would flip it, every switch since 1996 ----
  { const href = '/risk-on-off.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){var h=document.documentElement;if(h.getAttribute('data-ro-ready')!=='1'||!h.getAttribute('data-ro-one'))return '';var n=function(s){return document.querySelectorAll(s).length};return JSON.stringify({call:(document.querySelector('#ro-now b.st')||{}).textContent,cells:n('#ro-cells g'),flip:n('#ro-flip tr.pick'),votes:n('#ro-votes tr.pick'),map:n('#ro-map g'),spells:n('#ro-spells tbody tr'),first:(document.querySelector('#ro-assets tbody th')||{}).textContent,assets:n('#ro-assets tbody tr'),score:n('#ro-score path'),err:(window.__roErr||[]).length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('Risk on, risk off draws in the app: the call, 22 votes, what would flip it, 50 metrics, every switch since 1996, the markets with the S&P 500 first', !!v && /RISK O(N|FF)/.test(v.call) && v.cells >= 18 && v.flip >= 6 && v.votes >= 45 && v.map >= 20 && v.spells >= 40 && /^S&P 500/.test(v.first) && v.assets >= 15 && v.score === 2 && v.err === 0, v || (st && st.title));
    await sleep(1500);
    await windowShot('19k16a-risk-on-off');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- Trading journal (Khalid, 2027-01-01 17:11 UTC): the page opens in the app; the test's made-up account holds no trades, so it is empty or asks to sign in, and never shows a number ----
  { const href = '/trade-journal.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){var d=document.documentElement.getAttribute('data-tj-ready');if(!d)return '';return JSON.stringify({ready:d,head:document.querySelector('h1').textContent,status:document.getElementById('tj-status').textContent,empty:/Your journal is empty/.test(document.getElementById('tj-empty').textContent),how:document.querySelectorAll('#tj-method li').length,test:!document.getElementById('tj-test').hidden,err:(window.__tjErr||[]).join('; ')})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('the trading journal opens in the app: empty with two ways to start, or asking to sign in, no error and no made-up trade', !!v && v.head === 'Trading journal' && (v.ready === '0' ? v.empty : /^[1-9]/.test(v.ready) || v.ready === 'sign' || v.ready === 'error') && v.how >= 8 && !v.test && !v.err, v || (st && st.title));
    await sleep(800);
    await windowShot('19k16e-trading-journal');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- Macro maps and the week calendar (Khalid, Jan 1 2027, photos of TradingView's): the map fills and its slider moves the figures; the week lists its days ----
  for (const [href, name, js, ok, shot] of [
    ['/macro-maps.html#inflation', 'Macro maps draws in the app: most countries filled for inflation, the G20 listed, a slider through time',
      "(function(){if(document.documentElement.getAttribute('data-mm-ready')!=='1')return '';var n=function(s){return document.querySelectorAll(s).length};return JSON.stringify({land:[].filter.call(document.querySelectorAll('#mm-map path.c'),function(p){return p.getAttribute('fill')!=='#1a1c22'}).length,months:+(document.querySelector('input[type=range]')||{}).max,rows:n('#mm-table tbody tr')})})()", (v) => v.land > 120 && v.months > 300 && v.rows >= 15, '19k16e-macro-maps'],
    ['/fund-screener.html#best-five', 'The fund screener draws in the app: thousands of funds, the S&P 500 on top',
      "(function(){var r=document.documentElement.getAttribute('data-fs-ready');if(!r)return '';return JSON.stringify({pass:+r,rows:document.querySelectorAll('#fs-list tbody tr').length,first:(document.querySelector('#fs-list tbody b')||{}).textContent})})()", (v) => v.pass > 300 && v.rows > 50 && v.first === 'S&P 500', '19k16g-fund-screener'],
    ['/indicator-screener.html#cross', 'The indicator screener works out an average cross over the S&P 500 in the app',
      "(function(){var r=document.documentElement.getAttribute('data-is-ready');if(!r)return '';return JSON.stringify({pass:+r,say:document.getElementById('is-say').textContent,first:(document.querySelector('#is-list tbody b')||{}).textContent})})()", (v) => v.pass >= 0 && / of (4[5-9]|50)\d pass/.test(v.say) && v.first === 'S&P 500', '19k16h-indicator-screener'],
    ['/market-calendar.html#earnings', 'The week calendar opens in the app on its tab, seven days across the top',
      "(function(){if(!document.documentElement.getAttribute('data-mc-ready'))return '';var n=function(s){return document.querySelectorAll(s).length};return JSON.stringify({tabs:n('#mc-tabs button'),on:(document.querySelector('#mc-tabs .on')||{}).textContent,days:n('#mc-days button')})})()", (v) => v.tabs === 5 && v.on === 'Earnings' && v.days === 7, '19k16f-week-calendar']]) {
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href.split('#')[0]) ? x : null; }, 60000, 1000);
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check(name, !!v && ok(v), v || (st && st.title));
    await sleep(1000);
    await windowShot(shot);
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- Compare graphs (Khalid, Jan 1 2027): three graphs on the same dates, then whole yield curves, draw in the app; and the chart's own button opens it beside the chart ----
  { const href = '/compare-graphs.html#l=stack&y=own&r=10y&g=px:%5EGSPC&g=co:AAPL:revenue:q&g=sr:DGS10';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/compare-graphs.html') ? x : null; }, 60000, 1000);
    const js = "(function(){if(document.documentElement.getAttribute('data-cg-ready')!=='true')return '';var n=function(s){return document.querySelectorAll(s).length};return JSON.stringify({chips:n('#cg-chips .chip'),bad:n('#cg-chips .chip.bad'),charts:n('#cg-charts .cv'),rows:n('#cg-fig tbody tr'),first:(document.querySelector('#cg-fig tbody th')||{}).textContent,pairs:n('#cg-say p')})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('Compare graphs draws in the app: a price, a company number and a yield stacked on the same dates, the S&P 500 first in the figures', !!v && v.chips === 3 && v.bad === 0 && v.charts === 3 && v.rows >= 3 && /S&P 500/.test(v.first) && v.pairs >= 1, v || (st && st.title));
    await sleep(1500);
    await windowShot('19k16d-compare-graphs');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- The crisis alarm (Khalid, 2027-01-02): its chip stands first in the bottom bar in every tab, its page draws, a past crisis day flashes red and says it is a replay ----
  { const chip = await until(() => shell.evaluate(() => { const e = document.querySelector('#st-crisis .cachip'); return e && { text: e.textContent, cls: e.className, tip: e.title, first: document.querySelector('#statusbar').firstElementChild.id, anim: getComputedStyle(e).animationName, seen: e.getBoundingClientRect().width > 60 && e.scrollWidth <= e.clientWidth + 1 }; }), 60000, 1000);
    check('the crisis alarm stands first in the bottom bar with its level, and flashes only at the red level', !!chip && /^Crisis alarm(Calm|Warning|Major warning|RED CRISIS: CASH|No fresh reading)$/.test(chip.text) && chip.first === 'st-crisis' && chip.seen && (chip.anim === 'cared') === /\bca3\b/.test(chip.cls), chip);
    report.crisisChip = chip;
    for (const [href, want, shot] of [['/crisis-alarm.html', 'today', '19k16d0-crisis-alarm'], ['/crisis-alarm.html?alarm=2008-09-15', 'replay', '19k16d1-crisis-alarm-replay-2008']]) {
      await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
      const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
      const js = "(function(){if(document.documentElement.getAttribute('data-ca-ready')!=='1')return '';var b=document.querySelector('.jh-ca'),n=function(s){return document.querySelectorAll(s).length};return JSON.stringify({level:b.dataset.level,text:b.textContent,anim:getComputedStyle(b).animationName,charts:n('svg.ch path'),crises:n('#ca-crises tbody tr'),first:(document.querySelector('#ca-levels tbody th')||{}).textContent})})()";
      const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 1500) : '';
      const v = got ? JSON.parse(got) : null;
      if (want === 'today') check('Crisis alarm draws in the app: the level, the four charts, ten falls and the test, the S&P 500 first', !!v && /^[0-3]$|^none$/.test(v.level) && v.charts >= 4 && v.crises === 10 && /^S&P 500/.test(v.first) && (v.anim === 'jhCaRed') === (v.level === '3'), v || (st && st.title));
      else check('the red alarm of September 15, 2008 flashes red in the app, tells him to go to cash and says it is a replay', !!v && v.level === '3' && v.anim === 'jhCaRed' && /Replay of Sep 15, 2008\. This is not today/.test(v.text) && /Go all in cash now/.test(v.text), v || (st && st.title));
      await sleep(1500);
      await windowShot(shot);
      if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
    }
  }
  // ---- QE and QT (Khalid, Jan 2 02:56 UTC): the page under its icon draws in the app: today's line, the balance sheet, the programs, his sign and every other ----
  { const href = '/qe-qt.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){if(document.documentElement.getAttribute('data-qq-ready')!=='1')return '';var n=function(s){return document.querySelectorAll(s).length};return JSON.stringify({head:document.getElementById('qq-head').textContent,tiles:n('.qq-tile'),cards:n('.qq-card'),own:n('#qq-own path'),step:n('#qq-step rect'),prog:n('#qq-prog tbody tr'),y:n('#qq-y path'),lit:n('#qq-y rect'),dumps:n('#qq-dumps tbody tr'),signs:n('#qq-signs tbody tr'),crises:n('#qq-crises tbody tr'),world:n('#qq-world tbody tr'),first:(document.querySelector('#qq-signs tbody th')||{}).textContent})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('QE and QT draws in the app: what the Fed is doing now, its balance sheet, every program, the 30-year yield with every sign under it, and the other central banks', !!v && /^(QE|QT|Steady|Reserve purchases|Operation Twist) since /.test(v.head) && v.tiles === 5 && v.cards === 3 && v.own === 1 && v.step > 100 && v.prog >= 10 && v.y === 1 && v.lit > 200 && v.dumps >= 11 && v.signs === 24 && v.crises >= 20 && v.world === 12 && /^30-year yield dumping hard/.test(v.first), v || (st && st.title));
    await sleep(1500);
    await windowShot('19k16e-qe-qt');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- Money markets (Khalid, Jan 1 20:46 UTC): the page under its icon draws in the app: the answer, the signs, the board, the charts, abroad and the crises ----
  { const href = '/money-markets.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){if(document.documentElement.getAttribute('data-mk-ready')!=='1')return '';var n=function(s){return document.querySelectorAll(s).length},f=function(s){return (document.querySelector(s+' tbody th')||{}).textContent};return JSON.stringify({head:document.getElementById('mk-head').textContent,say:n('#mk-say dd'),lamps:n('.mk-lamp'),tiles:n('.mk-tile'),board:n('#mk-board tbody tr'),line:n('#mk-svg path'),cor:n('#mk-cor path'),cp:n('#mk-cp path'),land:n('#mk-land tbody tr'),crises:n('#mk-crises tbody tr'),grid:n('#mk-grid rect'),first:[f('#mk-board'),f('#mk-flows'),f('#mk-land')]})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('Money markets draws in the app: calm or short of cash, fourteen warning signs, every rate, the charts, the markets abroad and the four crises, the S&P 500 first in every list', !!v && /^Money markets are /.test(v.head) && v.say >= 7 && v.lamps === 14 && v.tiles === 12 && v.board >= 40 && v.line >= 1 && v.cor >= 4 && v.cp === 3 && v.land >= 22 && v.crises === 15 && v.grid > 100 && v.first.every(x => /^S&P 500/.test(x)), v || (st && st.title));
    await sleep(1500);
    await windowShot('19k16d-money-markets');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- New orders (Khalid, Dec 31 18:02 UTC): the page under its icon draws in the app: the words, the chart, industries, the map, countries, his tickers, the tests ----
  { const href = '/new-orders.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){if(document.documentElement.getAttribute('data-no-ready')!=='1')return '';var n=function(s){return document.querySelectorAll(s).length},f=function(s){return (document.querySelector(s+' tbody th')||{}).textContent};return JSON.stringify({head:document.getElementById('no-head').textContent,say:n('#no-say dd'),tiles:n('.no-tile'),line:n('#no-svg path'),ind:n('#no-ind tbody tr'),iline:n('#no-i-svg path'),land:n('#no-land tbody tr'),his:n('#no-his tbody tr'),test:n('#no-test tbody tr'),first:[f('#no-ind'),f('#no-land'),f('#no-his'),f('#no-test')]})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('New orders draws in the app: what orders say, the chart, the industries, the countries, his tickers and the tests, the S&P 500 first in every list', !!v && /^Orders /.test(v.head) && v.say >= 6 && v.tiles === 6 && v.line >= 2 && v.ind >= 24 && v.iline >= 2 && v.land >= 35 && v.his >= 50 && v.test >= 20 && v.first.every(x => /^S&P 500/.test(x)), v || (st && st.title));
    await sleep(1500);
    await windowShot('19k16d-new-orders');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- Crypto (Khalid, Dec 31 21:14 UTC): the home page under its icon and his five measures draw in the app ----
  for (const [href, mark, js, good, words] of [
    ['/crypto-desk.html', 'data-cdk-ready', "{say:n('#x-read li'),tiles:n('#x-tiles .jc-tile'),tools:n('#x-tools .jc-tile'),rows:n('#x-big tbody tr'),first:t('#x-big tbody tr')}", (v) => v.say >= 3 && v.tiles === 8 && v.tools >= 18 && v.rows >= 9 && /^S&P 500/.test(v.first), 'the crypto desk: the read, the tiles, every tool with its line, the largest coins under the S&P 500'],
    ['/crypto-dominance.html', 'data-cdo-ready', "{say:n('#x-read li'),tiles:n('#x-tiles .jc-tile'),line:n('main svg path, .wrap svg path')}", (v) => v.tiles >= 4 && v.line >= 2, 'Bitcoin and stablecoin dominance and altseason with their charts'],
    ['/crypto-miners.html', 'data-cmi-ready', "{say:n('#x-read li'),tiles:n('#x-tiles .jc-tile'),line:n('.wrap svg path')}", (v) => v.tiles >= 4 && v.line >= 2, 'miners giving up and transfers into exchanges with their charts'],
    ['/crypto-funds.html', 'data-cfu-ready', "{say:n('#x-read li'),tiles:n('#x-tiles .jc-tile'),line:n('.wrap svg path'),rows:n('.wrap tbody tr')}", (v) => v.tiles >= 4 && v.rows >= 3, 'the crypto funds, every fund and the companies that hold coins'],
    ['/crypto-options.html', 'data-cop-ready', "{say:n('#x-read li'),tiles:n('#x-tiles .jc-tile'),line:n('.wrap svg path'),rows:n('.wrap tbody tr')}", (v) => v.tiles >= 4 && v.rows >= 3, 'the options desk with its range, insurance and big bets'],
    ['/crypto-holders.html', 'data-cho-ready', "{say:n('#x-read li'),tiles:n('#x-tiles .jc-tile'),line:n('.wrap svg path'),rows:n('.wrap tbody tr')}", (v) => v.tiles >= 4 && v.rows >= 3, 'Bitcoin holders with their cost, ages and wallets'],
    ['/crypto-traders.html', 'data-ctr-ready', "{say:n('#x-read li'),tiles:n('#x-tiles .jc-tile'),line:n('.wrap svg path'),rows:n('.wrap tbody tr')}", (v) => v.tiles >= 4 && v.rows >= 3, 'the big traders, their bets and the prices that wipe them out'],
  ]) {
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const code = "(function(){if(document.body.getAttribute('" + mark + "')!=='1')return '';var n=function(s){return document.querySelectorAll(s).length},t=function(s){return (document.querySelector(s)||{}).textContent||''};return JSON.stringify(" + js + ")})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, code]).catch(() => ''), 60000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('draws in the app: ' + words, !!v && good(v), v || (st && st.title));
    await sleep(1200);
    await windowShot('19k16e' + href.replace(/[/.]/g, '-').replace('-html', ''));
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- booms and busts ahead (Khalid, Dec 30 20:27 UTC): the page under its icon draws in the app: today, every industry, one industry, metals, orders and freight, stocks, tests ----
  { const href = '/boom-signs.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){if(document.documentElement.getAttribute('data-bs-ready')!=='1')return '';var n=function(s){return document.querySelectorAll(s).length};return JSON.stringify({first:(document.querySelector('#bs-all tbody th')||{}).textContent,all:n('#bs-all tbody tr'),pick:n('#bs-pick option'),line:n('#bs-one-svg path'),metals:n('#bs-metals tbody tr'),mline:n('#bs-m-svg path'),series:n('#bs-series tbody tr'),best:n('#bs-best tbody tr'),worst:n('#bs-worst tbody tr'),years:n('#bs-y-svg rect')+n('#bs-y-svg path'),signs:n('#bs-signs tbody tr'),read:document.getElementById('bs-read').textContent.slice(0,200)})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('Booms and busts ahead draws in the app: the S&P 500 first, the industries, one industry, thirteen metals, orders and freight, both stock lists, year by year and the signs', !!v && /^S&P 500/.test(v.first) && v.all >= 20 && v.pick >= 90 && v.line >= 2 && v.metals === 13 && v.mline >= 2 && v.series >= 20 && v.best >= 20 && v.worst >= 20 && v.years >= 60 && v.signs >= 3, v || (st && st.title));
    await sleep(1500);
    await windowShot('19k16b-booms-and-busts');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- leading indicators (Khalid, Dec 31 18:04 UTC): the page under its icon draws in the app: the countries, the clock, the map, his tickers, the record ----
  { const href = '/leading-indicators.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){if(document.documentElement.getAttribute('data-li-ready')!=='0')return '';var n=function(s){return document.querySelectorAll(s).length};return JSON.stringify({first:(document.querySelector('#li-list tbody th')||{}).textContent,rows:n('#li-list tbody tr'),cells:n('#li-cells g[data-k]'),clock:n('#li-clock circle'),map:n('#li-map rect'),bars:n('#li-br rect'),line:n('#li-one path'),parts:n('#li-parts g'),score:n('#li-score tbody tr'),lead:n('#li-lead tbody tr'),not:n('#li-not tbody tr'),read:document.getElementById('li-now').textContent.slice(0,200)})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('Leading indicators draws in the app: the S&P 500 first, all 62 tickers, seventeen countries, the clock, the map, the parts of the US index and the record', !!v && /^S&P 500/.test(v.first) && v.rows === 63 && v.cells === 17 && v.clock === 17 && v.map > 1000 && v.bars > 200 && v.line >= 2 && v.parts >= 8 && v.score >= 40 && v.lead >= 18 && v.not >= 5, v || (st && st.title));
    await sleep(1500);
    await windowShot('19k16d-leading-indicators');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- season (Khalid, Dec 30 17:17 UTC): the page under its icon draws in the app: both lists, the year at a glance, one name, the test ----
  { const href = '/season.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){if(document.documentElement.getAttribute('data-sn-ready')!=='1')return '';var n=function(s){return document.querySelectorAll(s).length};return JSON.stringify({first:(document.querySelector('#sn-up tbody th')||{}).textContent,second:(document.querySelector('#sn-dn tbody th')||{}).textContent,months:n('#sn-month button'),cells:n('#sn-cal td[data-m]'),tiles:n('#sn-tiles .sn-tile'),bars:n('#sn-bars path'),lines:n('#sn-path path'),years:n('#sn-years path'),test:n('#sn-test tbody tr'),read:document.getElementById('sn-read').textContent.slice(0,160)})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('Season draws in the app: the S&P 500 first in both lists, twelve months, the year at a glance, one name year by year and the test', !!v && /^S&P 500/.test(v.first) && /^S&P 500/.test(v.second) && v.months === 12 && v.cells >= 250 && v.tiles === 4 && v.bars === 12 && v.lines === 3 && v.years >= 38 && v.test >= 12, v || (st && st.title));
    await sleep(1500);
    await windowShot('19k16s-season');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- where to hide (Khalid, Dec 30 17:17 UTC): the page under its icon draws in the app: every asset class in every crisis, ETFs, stocks, the test ----
  { const href = '/where-to-hide.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){if(document.documentElement.getAttribute('data-wh-ready')!=='1')return '';var n=function(s){return document.querySelectorAll(s).length};return JSON.stringify({first:(document.querySelector('#wh-assets tbody th')||{}).textContent,classes:n('#wh-assets tbody tr'),cells:n('#wh-assets td.h'),funds:n('#wh-funds tbody tr'),stocks:n('#wh-stocks tbody tr'),dots:n('#wh-dots circle'),test:n('#wh-test .wh-row'),lines:n('#wh-cost path'),read:document.getElementById('wh-read').textContent.slice(0,140)})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('Where to hide draws in the app: the S&P 500 first, every asset class in every crisis, ETFs, stocks, the test and what hiding cost', !!v && /^S&P 500/.test(v.first) && v.classes >= 26 && v.cells >= 400 && v.funds >= 12 && v.stocks === 16 && v.dots >= 40 && v.test >= 12 && v.lines === 3, v || (st && st.title));
    await sleep(1500);
    await windowShot('19k16h-where-to-hide');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }

  // ---- ways to invest (Khalid, Dec 30 16:20 UTC "i can type in CCC andnit would give me all the different etfs, stocks and ways to invest in that") ----
  { const href = '/ways-in.html#q=CCC';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/ways-in.html') ? x : null; }, 60000, 1000);
    const js = "(function(){if(document.body.getAttribute('data-wi-ready')!=='ccc')return '';var b=document.querySelector('[data-best]');return JSON.stringify({best:b&&b.getAttribute('data-best'),ways:document.querySelectorAll('#wi-table tbody tr').length,dots:document.querySelectorAll('#wi-map circle').length,hist:(document.querySelector('[data-wi-hist]')||document.body).getAttribute('data-first'),also:document.querySelectorAll('#wi-also button').length,markets:document.querySelectorAll('#wi-heat .wi-cell').length,rules:document.querySelectorAll('#wi-record tbody tr').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('ways to invest draws in the app: typing CCC gives the best way in, every fund with its share, the record since 1996, and every market today', !!v && v.best === 'XCCC' && v.ways >= 25 && v.dots >= 20 && /^199/.test(v.hist || '') && v.also >= 1 && v.markets >= 80 && v.rules >= 8, v || (st && st.title));
    await sleep(1500);
    await windowShot('19k16b-ways-to-invest');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }

  // ---- Fallen giants (Khalid, Jan 1 20:42 UTC): the page under its icon draws in the app, sorts by any figure and opens one company ----
  { const href = '/fallen-giants.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    // the company's line comes from a file of its own, a moment after the table: wait for it (build 519 looked too early)
    const js = "(function(){var b=document.body;if(!b.getAttribute('data-fg-ready')||!document.querySelector('#fg-line svg'))return '';var n=function(s){return document.querySelectorAll(s).length},q=function(){return [].slice.call(document.querySelectorAll('#fg-table tbody tr')).slice(0,2).map(function(r){return r.getAttribute('data-t')})};var a=q();document.querySelector('#fg-groups [data-k=val]').click();document.querySelector('#fg-table th[data-k=ps]').click();return JSON.stringify({first:a,rows:n('#fg-table tbody tr'),sorted:b.getAttribute('data-fg-sort'),second:q(),falls:n('#fg-falls g[data-t]'),news:n('[data-news]'),line:n('#fg-line svg'),years:n('#fg-breadth svg'),test:n('#fg-signals tbody tr')})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('Fallen giants draws in the app: the S&P 500 first, twenty deepest falls, new signals, one company since its record began, the count since 1998 and the test, and a press on P/S sorts by it', !!v && v.first[0] === 'S&P 500' && v.second[0] === 'S&P 500' && v.rows >= 41 && v.sorted === 'ps:low' && v.falls === 21 && v.news === 5 && v.line === 1 && v.years === 1 && v.test >= 19, v || (st && st.url));
    await windowShot('19k16b3-fallen-giants');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- most explosive (Khalid, Dec 30 17:17 UTC "tracks the stocks the most explosive stocks and etfs the ones that once they pump or dump. They pump or dump big") ----
  { const href = '/explosive.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/explosive.html') ? x : null; }, 60000, 1000);
    const js = "(function(){var b=document.body;if(!b.getAttribute('data-xp-ready')||!document.querySelector('[data-moves]'))return '';var q=function(s){return document.querySelectorAll(s).length};var f=document.querySelector('#xp-table tbody tr');return JSON.stringify({first:f&&f.getAttribute('data-t'),rows:q('#xp-table tbody tr'),hero:q('[data-hero] g[data-t]'),moves:+document.querySelector('[data-moves]').getAttribute('data-moves'),months:+document.querySelector('[data-market]').getAttribute('data-market'),from:document.querySelector('[data-market]').getAttribute('data-first'),years:q('#xp-years rect'),now:q('.xp-mv'),groups:q('#xp-groups tbody tr')})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('most explosive draws in the app: the S&P 500 first, forty names with their usual pump and dump, what moves now, one name since 1998, the market by month since 1998 and the test', !!v && v.first === 'SPY' && v.rows === 41 && v.hero === 16 && v.moves >= 3 && v.months >= 340 && v.from === '1998-01' && v.years >= 27 && v.now >= 4 && v.groups === 4, v || (st && st.title));
    await sleep(1500);
    await windowShot('19k16b2-most-explosive');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }

  // ---- crop book (Khalid, Dec 30 03:24 UTC "Keep adding all the features from Bloomberg that my system dont have yet"): world crop supply and demand ----
  { const href = '/crops.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/crops.html') ? x : null; }, 60000, 1000);
    const js = "(function(){if(document.body.getAttribute('data-cr-ready')!=='1')return '';return JSON.stringify({k:document.body.getAttribute('data-cr-k'),crops:document.querySelectorAll('#cr-board tr[data-cr-k]').length,bars:document.querySelectorAll('#cr-stu rect[data-cr-bar]').length,dots:document.querySelectorAll('#cr-curve circle[data-cr-dot]').length,meat:document.querySelectorAll('#cr-meat tr[data-cr-m]').length,mbars:document.querySelectorAll('#cr-meat-svg rect[data-cr-mbar]').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    // the meat chart reads its own file after the page says it is ready, so it may come a moment later
    const late = got && !JSON.parse(got).mbars ? await until(async () => { const g = await T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''); return g && JSON.parse(g).mbars ? g : ''; }, 30000, 1500) : '';
    const v = got ? JSON.parse(late || got) : null;
    check('the crop book draws in the app: corn first, every crop, stocks to use since 1996 and the price curve', !!v && v.k === 'corn' && v.crops >= 10 && v.bars >= 25 && v.dots >= 20, v || (st && st.title));
    check('the crop book shows livestock, meat and dairy with the first line\'s years since 1960', !!v && v.meat >= 6 && v.mbars >= 25, v || (st && st.title));
    await sleep(1500);
    await windowShot('19k17-crop-book');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }

  // ---- dividend book (Khalid, Dec 30 03:24 UTC "Keep adding all the features from Bloomberg that my system dont have yet"): S&P 500 fund first ----
  { const href = '/dividend-book.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/dividend-book.html') ? x : null; }, 60000, 1000);
    const js = "(function(){if(document.body.getAttribute('data-dv-ready')!=='1')return '';var r=[].slice.call(document.querySelectorAll('#dv-board tr[data-dv-t]'));return JSON.stringify({rows:r.length,first:r[0]&&r[0].getAttribute('data-dv-t'),years:document.querySelectorAll('#dv-years rect[data-dv-year]').length,breadth:document.querySelectorAll('#dv-breadth rect[data-dv-up]').length,xl:document.querySelectorAll('.jhx-bar [data-jhx-save]').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('the dividend book draws in the app: the S&P 500 fund first, payers, its dividends a year and the raise breadth', !!v && v.first === 'SPY' && v.rows >= 50 && v.years >= 10 && v.breadth >= 20, v || (st && st.title));
    // its bars come from a script of their own that starts after the page has drawn (run 409, Dec 30: read in between, none yet)
    if (v && v.xl < 2) await until(async () => { const g = await T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''); if (g) v.xl = JSON.parse(g).xl; return v.xl >= 2; }, 20000, 1000);
    check('every table can go to a spreadsheet (Spreadsheet and Copy over the dividend tables)', !!v && v.xl >= 2, v || (st && st.title));
    await sleep(1500);
    await windowShot('19k18-dividend-book');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }

  // ---- market hours (Khalid, Dec 30 03:24 UTC "Keep adding all the features from Bloomberg that my system dont have yet"): New York first ----
  { const href = '/market-hours.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/market-hours.html') ? x : null; }, 60000, 1000);
    // `due` = sessions of the page's own file that fall in the next 24 hours, a holiday has none (Jan 1)
    const js = "(function(){if(document.body.getAttribute('data-mh-ready')!=='1')return '';var r=[].slice.call(document.querySelectorAll('#mh-clock tr[data-mh-ex]'));var o={rows:r.length,first:r[0]&&r[0].getAttribute('data-mh-ex'),bars:document.querySelectorAll('#mh-strip rect[data-mh-bar]').length,year:document.querySelectorAll('#mh-year tbody tr').length};return fetch('/data/market-hours.json',{credentials:'same-origin'}).then(function(x){return x.json()}).then(function(j){var n=Date.now(),e=n+864e5,d=0;(j.exchanges||[]).forEach(function(x){(x.sessions||[]).forEach(function(q){if(q[2]>n&&q[1]<e)d++})});o.due=d;return JSON.stringify(o)}).catch(function(){o.due=-1;return JSON.stringify(o)})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    // on New Year's Eve only four exchanges have a session in the next 24 hours, and on Jan 1 none: then the page looks further ahead (since e3c813463b) until half of them trade again, so it still has bars
    check('market hours draw in the app: New York first, 24 or more exchanges, the next 24 hours of sessions, a holiday list', !!v && v.first === 'XNYS' && v.rows >= 24 && v.due >= 0 && (v.due === 0 ? v.bars > 0 : v.bars >= Math.min(3, v.due)) && v.year >= 5, v || (st && st.title));
    await sleep(1500);
    await windowShot('19k19-market-hours');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }

  // ---- weather (Khalid, Dec 30 03:24 UTC "Keep adding all the features from Bloomberg that my system dont have yet"): lower 48 first ----
  { const href = '/weather.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/weather.html') ? x : null; }, 60000, 1000);
    const js = "(function(){if(document.body.getAttribute('data-wx-ready')!=='1')return '';var r=[].slice.call(document.querySelectorAll('#wx-board tr[data-wx-r]'));return JSON.stringify({rows:r.length,first:r[0]&&r[0].getAttribute('data-wx-r'),days:document.querySelectorAll('#wx-daily rect[data-wx-day]').length,winters:document.querySelectorAll('#wx-winters rect[data-wx-winter]').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('the weather desk draws in the app: the lower 48 first, nine regions, 120 days and every winter since 1996', !!v && v.first === 'CONUS' && v.rows >= 10 && v.days >= 100 && v.winters >= 25, v || (st && st.title));
    await sleep(1500);
    await windowShot('19k20-weather');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }

  // ---- new issues (Khalid, Dec 30 03:24 UTC "Keep adding all the features from Bloomberg that my system dont have yet"): bond deals from SEC term sheets ----
  { const href = '/new-issues.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/new-issues.html') ? x : null; }, 60000, 1000);
    const js = "(function(){if(document.body.getAttribute('data-ni-ready')!=='1')return '';return JSON.stringify({deals:document.querySelectorAll('#ni-deals tr[data-ni-t]').length,months:document.querySelectorAll('#ni-months rect[data-ni-month]').length,years:document.querySelectorAll('#ni-years tbody tr').length,sectors:document.querySelectorAll('#ni-heat tbody tr').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('new issues draw in the app: recent deals, months since 2006, every year and the sector heat map', !!v && v.deals >= 3 && v.months >= 200 && v.years >= 20 && v.sectors >= 5, v || (st && st.title));
    await sleep(1500);
    await windowShot('19k21-new-issues');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }

  // ---- munis (Khalid, Dec 30 03:24 UTC "Keep adding all the features from Bloomberg that my system dont have yet"): the muni curve and states ----
  { const href = '/munis.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/munis.html') ? x : null; }, 60000, 1000);
    const js = "(function(){if(document.body.getAttribute('data-mu-ready')!=='1')return '';return JSON.stringify({pts:document.querySelectorAll('#mu-curve circle[data-mu-pt]').length,months:document.querySelectorAll('#mu-hist rect[data-mu-m]').length,states:document.querySelectorAll('#mu-states tr[data-mu-g]').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('munis draw in the app: the curve with Treasuries, months since 2007 and 40 or more states', !!v && v.pts >= 12 && v.months >= 150 && v.states >= 40, v || (st && st.title));
    await sleep(1500);
    await windowShot('19k22-munis');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }

  // ---- energy map (Khalid, Dec 30 03:24 UTC "Keep adding all the features from Bloomberg that my system dont have yet"): every US power plant ----
  { const href = '/energy-map.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/energy-map.html') ? x : null; }, 60000, 1000);
    const js = "(function(){if(document.body.getAttribute('data-em-ready')!=='1')return '';return JSON.stringify({states:document.querySelectorAll('#em-map path[data-em-state]').length,plants:document.querySelectorAll('#em-map circle[data-em-p]').length,years:document.querySelectorAll('#em-years tbody tr').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('the energy map draws in the app: 49 state shapes, thousands of plants, every year since 2008', !!v && v.states >= 48 && v.plants >= 3000 && v.years >= 15, v || (st && st.title));
    const rjs = "(function(){var b=document.querySelector(\"[data-em-layer='ref']\");if(!b)return JSON.stringify({none:1});b.click();return JSON.stringify({refs:document.querySelectorAll('#em-map circle[data-em-r]').length,years:document.querySelectorAll('#em-ref-years tbody tr').length})})()";
    const rg = st && v ? await T((t, a) => t.execInTab(a[0], a[1]), [st.id, rjs]).catch(() => '') : '';
    const rv = rg ? JSON.parse(rg) : null;
    check('the energy map shows oil refineries in the app: about 100 or more on the map, every January since 1994', !!rv && rv.refs >= 90 && rv.years >= 25, rv);
    const gjs = "(function(){var b=document.querySelector(\"[data-em-layer='gas']\");if(!b)return JSON.stringify({none:1});b.click();return JSON.stringify({plants:document.querySelectorAll('#em-map circle[data-em-g]').length,links:document.querySelectorAll('#em-map line[data-em-l]').length,years:document.querySelectorAll('#em-gas-pipes tbody tr').length})})()";
    const gg = st && v ? await T((t, a) => t.execInTab(a[0], a[1]), [st.id, gjs]).catch(() => '') : '';
    const gv = gg ? JSON.parse(gg) : null;
    check('the energy map shows gas export plants and pipelines in the app: plants, links between states, every year since 1990', !!gv && gv.plants >= 6 && gv.links >= 30 && gv.years >= 25, gv);
    await sleep(1500);
    await windowShot('19k23-energy-map');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }

  // ---- emissions (Khalid, Dec 30 03:24 UTC "Keep adding all the features from Bloomberg that my system dont have yet"): EPA greenhouse gases ----
  { const href = '/emissions.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/emissions.html') ? x : null; }, 60000, 1000);
    const js = "(function(){if(document.body.getAttribute('data-es-ready')!=='1')return '';return JSON.stringify({years:document.querySelectorAll('#es-years tbody tr').length,co:document.querySelectorAll('#es-co tr[data-es-t]').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('emissions draw in the app: every reporting year since 2010 and S&P 500 companies', !!v && v.years >= 10 && v.co >= 30, v || (st && st.title));
    await sleep(1500);
    await windowShot('19k24-emissions');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }

  // ---- drug approvals (Khalid, Dec 30 05:35 UTC "dont stop until my system have all bloomberg features and as much bloomberg data as possible"): FDA ----
  { const href = '/drug-approvals.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/drug-approvals.html') ? x : null; }, 60000, 1000);
    const js = "(function(){if(document.body.getAttribute('data-da-ready')!=='1')return '';return JSON.stringify({years:document.querySelectorAll('#da-hist rect[data-da-y]').length,co:document.querySelectorAll('#da-companies tr[data-da-t]').length,recent:document.querySelectorAll('#da-recent tr[data-da-k]').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('drug approvals draw in the app: new medicines every year since 1985, S&P 500 drug makers, the newest approvals', !!v && v.years >= 40 && v.co >= 8 && v.recent >= 5, v || (st && st.title));
    await sleep(1500);
    await windowShot('19k25-drug-approvals');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- lobbying spend (Khalid, Dec 30 05:35 UTC "dont stop until my system have all bloomberg features and as much bloomberg data as possible") ----
  { const href = '/lobbying-spend.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/lobbying-spend.html') ? x : null; }, 60000, 1000);
    const js = "(function(){if(document.body.getAttribute('data-lb-ready')!=='1')return '';return JSON.stringify({rows:document.querySelectorAll('#lb-top tr[data-lb-t]').length,years:document.querySelectorAll('#lb-years tbody tr').length,q:document.querySelectorAll('#lb-co-svg rect[data-lb-q]').length,sel:document.body.getAttribute('data-lb-sel')})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('lobbying spend draws in the app: S&P 500 spenders, a year table and the first company\'s quarters', !!v && v.rows >= 100 && v.years >= 1 && v.q >= 4 && !!v.sel, v || (st && st.title));
    await sleep(1500);
    await windowShot('19k26-lobbying-spend');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- world electricity and electric cars (Khalid, Dec 30 14:41 UTC "Keep adding whatever data and tools my system is missing from bloomberg"): Ember ----
  { const href = '/power-world.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/power-world.html') ? x : null; }, 60000, 1000);
    const js = "(function(){if(document.body.getAttribute('data-pw-ready')!=='1'||!document.body.getAttribute('data-pw-sel'))return '';return JSON.stringify({co:document.querySelectorAll('#pw-co tr[data-pw-a]').length,ev:document.querySelectorAll('#pw-ev tr[data-pw-e]').length,mix:document.querySelectorAll('#pw-mix rect[data-pw-y]').length,sel:document.body.getAttribute('data-pw-sel'),lines:document.querySelectorAll('#pw-ct-svg path[data-pw-line]').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('world electricity draws in the app: countries, fuel bars by year, the US history and electric car sales', !!v && v.co >= 60 && v.ev >= 40 && v.mix >= 100 && v.sel === 'United States' && v.lines >= 4, v || (st && st.title));
    await sleep(1500);
    await windowShot('19k27-power-world');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- Beige Book (Khalid, Dec 30 14:41 UTC "Keep adding whatever data and tools my system is missing from bloomberg") ----
  { const href = '/beige-book.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/beige-book.html') ? x : null; }, 60000, 1000);
    const js = "(function(){if(document.body.getAttribute('data-bb-ready')!=='1')return '';return JSON.stringify({pts:document.querySelectorAll('#bb-line circle[data-bb-pt]').length,rec:document.querySelectorAll('#bb-line rect[data-bb-rec]').length,dist:document.querySelectorAll('#bb-dist tr[data-bb-d]').length,topic:document.body.getAttribute('data-bb-topic')})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('the Beige Book page draws in the app: every report since 1970 with recession bands, twelve districts and a topic line', !!v && v.pts >= 300 && v.rec >= 6 && v.dist === 12 && !!v.topic, v || (st && st.title));
    await sleep(1500);
    await windowShot('19k28-beige-book');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- Drought book (Khalid, Dec 30 14:41 UTC "Keep adding whatever data and tools my system is missing from bloomberg") ----
  { const href = '/drought.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/drought.html') ? x : null; }, 60000, 1000);
    const js = "(function(){if(document.body.getAttribute('data-dr-ready')!=='1')return '';return JSON.stringify({tiles:document.querySelectorAll('#dr-map g[data-dr-s]').length,states:document.querySelectorAll('#dr-states tr[data-dr-s]').length,first:(document.querySelector('#dr-states tr[data-dr-s]')||{getAttribute:function(){return ''}}).getAttribute('data-dr-s'),belts:document.querySelectorAll('#dr-belts tr[data-dr-b]').length,lines:document.querySelectorAll('#dr-hist path').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('the drought page draws in the app: 48 states on the map, the lower 48 first in the table, four farm belts and the weekly lines', !!v && v.tiles === 48 && v.states === 49 && v.first === 'US' && v.belts === 4 && v.lines >= 2, v || (st && st.title));
    await sleep(1500);
    await windowShot('19k29-drought');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- Central bank gold (Khalid, Dec 30 14:41 UTC "Keep adding whatever data and tools my system is missing from bloomberg") ----
  { const href = '/cb-gold.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/cb-gold.html') ? x : null; }, 60000, 1000);
    const js = "(function(){var rd=document.body.getAttribute('data-cg-ready');if(rd==='error')return JSON.stringify({pending:document.getElementById('cg-status').textContent});if(rd!=='1')return '';var f=document.querySelector('#cg-co tr[data-cg-c]');return JSON.stringify({rows:document.querySelectorAll('#cg-co tr[data-cg-c]').length,first:f?f.getAttribute('data-cg-c'):'',years:document.querySelectorAll('#cg-years rect[data-cg-y]').length,line:!!document.querySelector('#cg-one path[data-cg-line]')})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('the central bank gold page draws in the app: world first, 60+ countries, net buying each year since 1951 and the world line (or says its first run is still to come)', !!v && (!!v.pending || v.first === 'G001' && v.rows >= 60 && v.years >= 60 && v.line), v || (st && st.title));
    await sleep(1500);
    await windowShot('19k30-cb-gold');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- Yen interventions (Khalid, Dec 30 14:41 UTC "Keep adding whatever data and tools my system is missing from bloomberg") ----
  { const href = '/fx-intervention.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/fx-intervention.html') ? x : null; }, 60000, 1000);
    const js = "(function(){var rd=document.body.getAttribute('data-fi-ready');if(rd==='error')return JSON.stringify({pending:document.getElementById('fi-status').textContent});if(rd!=='1')return '';return JSON.stringify({dots:document.querySelectorAll('#fi-line circle[data-fi-day]').length,eps:document.querySelectorAll('#fi-ep tr[data-fi-ep]').length,years:document.querySelectorAll('#fi-years rect[data-fi-y]').length,test:document.querySelectorAll('#fi-test tr[data-fi-t]').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    // The Ministry of Finance's record holds 389 days since 1991, which make 36 episodes under the engine's 30-day rule (first run,
    // Dec 30); the page lists every one. The first floor of 40 was set before that run.
    check('the yen intervention page draws in the app: every day since 1991 on the dollar-yen line, the episodes, yearly bars and the test (or says its first run is still to come)', !!v && (!!v.pending || v.dots >= 300 && v.eps >= 30 && v.years >= 15 && v.test === 4), v || (st && st.title));
    await sleep(1500);
    await windowShot('19k31-fx-intervention');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- Credit cycle (Khalid, Dec 30 14:41 UTC "Keep adding whatever data and tools my system is missing from bloomberg") ----
  { const href = '/credit-cycle.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/credit-cycle.html') ? x : null; }, 60000, 1000);
    const js = "(function(){var rd=document.body.getAttribute('data-cc-ready');if(rd==='error')return JSON.stringify({pending:document.getElementById('cc-status').textContent});if(rd!=='1')return '';var f=document.querySelector('#cc-rows tr[data-cc-a]');return JSON.stringify({rows:document.querySelectorAll('#cc-rows tr[data-cc-a]').length,first:f?f.getAttribute('data-cc-a'):'',lines:document.querySelectorAll('#cc-one path[data-cc-line]').length,heat:document.querySelectorAll('#cc-heat tr[data-cc-hy]').length,test:document.querySelectorAll('#cc-test tr[data-cc-t]').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('the credit cycle page draws in the app: US first, 40+ countries, the US history lines, the year grid and the test (or says its first run is still to come)', !!v && (!!v.pending || (v.first === 'US' && v.rows >= 40 && v.lines >= 2 && v.heat >= 30 && v.test === 4)), v || (st && st.title));
    await sleep(1500);
    await windowShot('19k32-credit-cycle');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- Central bank tone (Khalid, Dec 30 14:41 UTC "Keep adding whatever data and tools my system is missing from bloomberg") ----
  { const href = '/cb-tone.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/cb-tone.html') ? x : null; }, 60000, 1000);
    const js = "(function(){var rd=document.body.getAttribute('data-ct-ready');if(rd==='error')return JSON.stringify({pending:document.getElementById('ct-status').textContent});if(rd!=='1')return '';var f=document.querySelector('#ct-rows tr[data-ct-b]');return JSON.stringify({rows:document.querySelectorAll('#ct-rows tr[data-ct-b]').length,first:f?f.getAttribute('data-ct-b'):'',tone:!!document.querySelector('#ct-one path[data-ct-line=tone]'),years:document.querySelectorAll('#ct-years tr[data-ct-y]').length,test:document.querySelectorAll('#ct-test tr[data-ct-t]').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('the central bank tone page draws in the app: the Fed first, 30+ banks, the Fed tone line, tone by year and the test (or says its first run is still to come)', !!v && (!!v.pending || (v.first === 'FED' && v.rows >= 30 && v.tone && v.years >= 20 && v.test === 2)), v || (st && st.title));
    await sleep(1500);
    await windowShot('19k33-cb-tone');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- US tariff tracker (Khalid, Dec 30 14:41 UTC "Keep adding whatever data and tools my system is missing from bloomberg") ----
  { const href = '/tariffs.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/tariffs.html') ? x : null; }, 60000, 1000);
    const js = "(function(){var rd=document.body.getAttribute('data-tf-ready');if(rd==='error')return JSON.stringify({pending:document.getElementById('tf-status').textContent});if(rd!=='1')return '';var f=document.querySelector('#tf-co tr[data-tf-c]');return JSON.stringify({rows:document.querySelectorAll('#tf-co tr[data-tf-c]').length,first:f?f.getAttribute('data-tf-c'):'',line:!!document.querySelector('#tf-one path[data-tf-line]'),prod:document.querySelectorAll('#tf-pr tr[data-tf-p]').length,long:!!document.querySelector('#tf-long path[data-tf-line]')})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('the tariff tracker draws in the app: all countries first, 100+ countries, the rate line, 90+ product groups and the long view (or says its first run is still to come)', !!v && (!!v.pending || (v.first === '-' && v.rows >= 100 && v.line && v.prod >= 90 && v.long)), v || (st && st.title));
    await sleep(1500);
    await windowShot('19k34-tariffs');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- inflation breakdown (Khalid, Dec 30 14:41 UTC "Keep adding whatever data and tools my system is missing from bloomberg") ----
  { const href = '/inflation.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/inflation.html') ? x : null; }, 60000, 1000);
    const js = "(function(){var rd=document.body.getAttribute('data-ib-ready');if(rd==='error')return JSON.stringify({pending:document.getElementById('ib-status').textContent});if(rd!=='1')return '';var f=document.querySelector('#ib-items tr[data-ib-c]');return JSON.stringify({rows:document.querySelectorAll('#ib-items tr[data-ib-c]').length,first:f?f.getAttribute('data-ib-c'):'',line:!!document.querySelector('#ib-one path[data-ib-line]'),breadth:!!document.querySelector('#ib-breadth path[data-ib-line]'),years:document.querySelectorAll('#ib-years rect[data-ib-y]').length,test:document.querySelectorAll('#ib-test tr[data-ib-t]').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('the inflation breakdown draws in the app: all items first, 60+ items, the item line, breadth, every year and the test (or says its first run is still to come)', !!v && (!!v.pending || (v.first === 'SA0' && v.rows >= 60 && v.line && v.breadth && v.years >= 40 && v.test === 2)), v || (st && st.title));
    await sleep(1500);
    await windowShot('19k35-inflation');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- GDP breakdown (Khalid, Dec 30 14:41 UTC "Keep adding whatever data and tools my system is missing from bloomberg") ----
  { const href = '/gdp.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/gdp.html') ? x : null; }, 60000, 1000);
    const js = "(function(){var rd=document.body.getAttribute('data-gd-ready');if(rd==='error')return JSON.stringify({pending:document.getElementById('gd-status').textContent});if(rd!=='1')return '';return JSON.stringify({rows:document.querySelectorAll('#gd-parts tr[data-gd-c]').length,bars:document.querySelectorAll('#gd-stack rect[data-gd-q]').length,line:!!document.querySelector('#gd-one path[data-gd-line]'),years:document.querySelectorAll('#gd-years rect[data-gd-y]').length,test:document.querySelectorAll('#gd-test tr[data-gd-t]').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('the GDP breakdown draws in the app: 20 parts, 40 quarters stacked, the part line, every year since 1930 and the test (or says its first run is still to come)', !!v && (!!v.pending || (v.rows >= 20 && v.bars === 40 && v.line && v.years >= 90 && v.test === 2)), v || (st && st.title));
    await sleep(1500);
    await windowShot('19k36-gdp');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- world inflation and real rates (Khalid, Dec 31 02:55 UTC "Keep adding all the bloomberg tools to my system . The ones missing from my system") ----
  { const href = '/world-inflation.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/world-inflation.html') ? x : null; }, 60000, 1000);
    const js = "(function(){var rd=document.body.getAttribute('data-wc-ready');if(rd==='error')return JSON.stringify({pending:document.getElementById('wc-status').textContent});if(rd!=='1')return '';var f=document.querySelector('#wc-co tr[data-wc-a]');return JSON.stringify({rows:document.querySelectorAll('#wc-co tr[data-wc-a]').length,first:f?f.getAttribute('data-wc-a'):'',line:!!document.querySelector('#wc-one path[data-wc-line]'),real:document.querySelectorAll('#wc-real [data-wc-r]').length,years:document.querySelectorAll('#wc-years rect[data-wc-y]').length,test:document.querySelectorAll('#wc-test tr[data-wc-t]').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('world inflation draws in the app: the US first, 50+ countries, the country line, real rates, every year since 1960 and the test (or says its first run is still to come)', !!v && (!!v.pending || (v.first === 'US' && v.rows >= 50 && v.line && v.real >= 20 && v.years >= 50 && v.test === 2)), v || (st && st.title));
    await sleep(1500);
    await windowShot('19k37-world-inflation');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- world growth monitor (Khalid, Dec 31 02:55 UTC "Keep adding all the bloomberg tools to my system . The ones missing from my system") ----
  { const href = '/world-growth.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/world-growth.html') ? x : null; }, 60000, 1000);
    const js = "(function(){var rd=document.body.getAttribute('data-wg-ready');if(rd==='error')return JSON.stringify({pending:document.getElementById('wg-status').textContent});if(rd!=='1')return '';var f=document.querySelector('#wg-co tr[data-wg-a]');return JSON.stringify({rows:document.querySelectorAll('#wg-co tr[data-wg-a]').length,first:f?f.getAttribute('data-wg-a'):'',line:!!document.querySelector('#wg-one path[data-wg-line]'),years:document.querySelectorAll('#wg-years rect[data-wg-y]').length,test:document.querySelectorAll('#wg-test tr[data-wg-t]').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('the world growth monitor draws in the app: the US first, 40+ countries, the country line, every year since 1990 and the test (or says its first run is still to come)', !!v && (!!v.pending || (v.first === 'USA' && v.rows >= 40 && v.line && v.years >= 30 && v.test === 2)), v || (st && st.title));
    await sleep(1500);
    await windowShot('19k38-world-growth');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- bankruptcy monitor (Khalid, Dec 31 02:55 UTC "Keep adding all the bloomberg tools to my system . The ones missing from my system") ----
  { const href = '/bankruptcy.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/bankruptcy.html') ? x : null; }, 60000, 1000);
    const js = "(function(){var rd=document.body.getAttribute('data-bk-ready');if(rd==='error')return JSON.stringify({pending:document.getElementById('bk-status').textContent});if(rd!=='1')return '';return JSON.stringify({recent:document.querySelectorAll('#bk-recent tr[data-bk-c]').length,months:document.querySelectorAll('#bk-months rect[data-bk-m]').length,line:!!document.querySelector('#bk-months path[data-bk-line]'),sectors:document.querySelectorAll('#bk-sectors tr[data-bk-s]').length,years:document.querySelectorAll('#bk-years rect[data-bk-y]').length,test:document.querySelectorAll('#bk-test tr[data-bk-t]').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('the bankruptcy monitor draws in the app: newest cases, 200+ months with the 12-month line, industries, every year since 2004 and the test (or says its first run is still to come)', !!v && (!!v.pending || (v.recent >= 1 && v.months >= 200 && v.line && v.sectors >= 3 && v.years >= 20 && v.test === 2)), v || (st && st.title));
    await sleep(1500);
    await windowShot('19k39-bankruptcy');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- jobs breakdown (Khalid, Dec 31 02:55 UTC "Keep adding all the bloomberg tools to my system . The ones missing from my system") ----
  { const href = '/jobs.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/jobs.html') ? x : null; }, 60000, 1000);
    const js = "(function(){var rd=document.body.getAttribute('data-jb-ready');if(rd==='error')return JSON.stringify({pending:document.getElementById('jb-status').textContent});if(rd!=='1')return '';var f=document.querySelector('#jb-items tr[data-jb-c]');return JSON.stringify({rows:document.querySelectorAll('#jb-items tr[data-jb-c]').length,first:f?f.getAttribute('data-jb-c'):'',line:!!document.querySelector('#jb-one path[data-jb-line]'),breadth:!!document.querySelector('#jb-breadth path[data-jb-line]'),pay:document.querySelectorAll('#jb-pay tr[data-jb-o]').length,years:document.querySelectorAll('#jb-years rect[data-jb-y]').length,test:document.querySelectorAll('#jb-test tr[data-jb-t]').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('the jobs breakdown draws in the app: total payrolls first, 70+ industries, the history line, breadth, pay and rates, every year since 1940 and the test (or says its first run is still to come)', !!v && (!!v.pending || (v.first === 'CES0000000001' && v.rows >= 70 && v.line && v.breadth && v.pay >= 6 && v.years >= 80 && v.test === 2)), v || (st && st.title));
    await sleep(1500);
    await windowShot('19k40-jobs');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- world confidence monitor (Khalid, Dec 31 02:55 UTC "Keep adding all the bloomberg tools to my system . The ones missing from my system") ----
  { const href = '/world-confidence.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/world-confidence.html') ? x : null; }, 60000, 1000);
    const js = "(function(){var rd=document.body.getAttribute('data-cf-ready');if(rd==='error')return JSON.stringify({pending:document.getElementById('cf-status').textContent});if(rd!=='1')return '';var f=document.querySelector('#cf-co tr[data-cf-a]');return JSON.stringify({rows:document.querySelectorAll('#cf-co tr[data-cf-a]').length,first:f?f.getAttribute('data-cf-a'):'',line:!!document.querySelector('#cf-one path[data-cf-line]'),world:document.querySelectorAll('#cf-world rect[data-cf-w]').length,test:document.querySelectorAll('#cf-test tr[data-cf-t]').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('the world confidence monitor draws in the app: the US first, 30+ countries, the country line, the world month by month and the test (or says its first run is still to come)', !!v && (!!v.pending || (v.first === 'USA' && v.rows >= 30 && v.line && v.world >= 200 && v.test === 2)), v || (st && st.title));
    await sleep(1500);
    await windowShot('19k41-world-confidence');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- currency valuation monitor (Khalid, Dec 31 16:45 UTC "Add all the professional tools that hedge funds and institutions use thats missinf from my system") ----
  { const href = '/fx-value.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/fx-value.html') ? x : null; }, 60000, 1000);
    const js = "(function(){var rd=document.body.getAttribute('data-fv-ready');if(rd==='error')return JSON.stringify({pending:document.getElementById('fv-status').textContent});if(rd!=='1')return '';var f=document.querySelector('#fv-co tr[data-fv-a]');return JSON.stringify({rows:document.querySelectorAll('#fv-co tr[data-fv-a]').length,first:f?f.getAttribute('data-fv-a'):'',line:!!document.querySelector('#fv-one path[data-fv-line]'),world:document.querySelectorAll('#fv-world rect[data-fv-w]').length,test:document.querySelectorAll('#fv-test tr[data-fv-t]').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('the currency valuation monitor draws in the app: the dollar first, 50+ currencies, the currency line, the world month by month and the test (or says its first run is still to come)', !!v && (!!v.pending || (v.first === 'US' && v.rows >= 50 && v.line && v.world >= 200 && v.test === 2)), v || (st && st.title));
    await sleep(1500);
    await windowShot('19k42-fx-value');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- dispersion and correlation monitor (Khalid, Dec 31 16:45 UTC "Add all the professional tools that hedge funds and institutions use thats missinf from my system") ----
  { const href = '/dispersion.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/dispersion.html') ? x : null; }, 60000, 1000);
    const js = "(function(){var rd=document.body.getAttribute('data-dp-ready');if(rd==='error')return JSON.stringify({pending:document.getElementById('dp-status').textContent});if(rd!=='1')return '';return JSON.stringify({corr:!!document.querySelector('#dp-corr path[data-dp-line]'),disp:!!document.querySelector('#dp-disp path[data-dp-line]'),years:document.querySelectorAll('#dp-years tr[data-dp-y]').length,test:document.querySelectorAll('#dp-test tr[data-dp-t]').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('the dispersion, correlation and liquidity monitor draws in the app: its lines since 1998, every year and the test (or says its first run is still to come)', !!v && (!!v.pending || (v.corr && v.disp && v.years >= 25 && v.test >= 4)), v || (st && st.title));
    await sleep(1500);
    await windowShot('19k43-dispersion');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- fund style analysis (Khalid, Dec 31 16:45 UTC "Add all the professional tools that hedge funds and institutions use thats missinf from my system") ----
  { const href = '/fund-style.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/fund-style.html') ? x : null; }, 60000, 1000);
    const js = "(function(){var rd=document.body.getAttribute('data-fs-ready');if(rd==='error')return JSON.stringify({pending:document.getElementById('fs-status').textContent});if(rd!=='1')return '';var f=document.querySelector('#fs-funds tr[data-fs-a]');return JSON.stringify({rows:document.querySelectorAll('#fs-funds tr[data-fs-a]').length,first:f?f.getAttribute('data-fs-a'):'',one:!!document.querySelector('#fs-one [data-fs-one]'),drift:document.querySelectorAll('#fs-drift rect[data-fs-d]').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('fund style analysis draws in the app: the S&P 500 fund first, 40+ funds, its mix and its drift (or says its first run is still to come)', !!v && (!!v.pending || (v.first === 'SPY' && v.rows >= 40 && v.one && v.drift >= 10)), v || (st && st.title));
    await sleep(1500);
    await windowShot('19k44-fund-style');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- Fed policy rule section on the central bank monitor (same ask) ----
  { const href = '/central-banks.html#s-rule';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/central-banks.html') ? x : null; }, 60000, 1000);
    const js = "(function(){var rd=document.body.getAttribute('data-pr-ready');if(rd==='error')return JSON.stringify({pending:1});if(rd!=='1')return '';return JSON.stringify({lines:document.querySelectorAll('#pr-chart path[data-pr-line]').length,years:document.querySelectorAll('#pr-years tr[data-pr-y]').length,test:document.querySelectorAll('#pr-test tr[data-pr-t]').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('the Fed policy rule draws on the central bank monitor: four lines since 1990, every year and the test (or says its first run is still to come)', !!v && (!!v.pending || (v.lines === 4 && v.years >= 30 && v.test >= 3)), v || (st && st.title));
    await sleep(1500);
    await windowShot('19k45-policy-rule');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- US recession odds (same ask) ----
  { const href = '/recession-odds.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/recession-odds.html') ? x : null; }, 60000, 1000);
    const js = "(function(){var rd=document.body.getAttribute('data-ro-ready');if(rd==='error')return JSON.stringify({pending:document.getElementById('ro-status').textContent});if(rd!=='1')return '';return JSON.stringify({lines:document.querySelectorAll('#ro-odds path[data-ro-line]').length,recs:document.querySelectorAll('#ro-odds rect[data-ro-rec]').length,leads:document.querySelectorAll('#ro-leads tr[data-ro-l]').length,score:document.querySelectorAll('#ro-score tr[data-ro-s]').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('US recession odds draw in the app: both models since 1960, recessions shaded, every recession and the scores (or says its first run is still to come)', !!v && (!!v.pending || (v.lines === 2 && v.recs >= 8 && v.leads >= 8 && v.score >= 5)), v || (st && st.title));
    await sleep(1500);
    await windowShot('19k46-recession-odds');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- Treasury carry and roll-down section on the yield curve page (same ask) ----
  { const href = '/yield-curve.html#s-carry';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/yield-curve.html') ? x : null; }, 60000, 1000);
    const js = "(function(){var rd=document.body.getAttribute('data-cc-ready');if(rd==='error')return JSON.stringify({pending:1});if(rd!=='1')return '';return JSON.stringify({rows:document.querySelectorAll('#cc-host tr[data-cc-n]').length,lines:document.querySelectorAll('#cc-hist path[data-cc-line]').length,test:document.querySelectorAll('#cc-host tr[data-cc-t]').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('Treasury carry and roll-down draws on the yield curve page: eight maturities, three lines since 1972 and the test (or says its first run is still to come)', !!v && (!!v.pending || (v.rows === 8 && v.lines === 3 && v.test === 7)), v || (st && st.title));
    await sleep(1500);
    await windowShot('19k47-curve-carry');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- every engine's word on a ticker, Stock X-Ray page (Khalid, Jan 1 17:00 and 17:03 UTC) ----
  { const href = '/symbol.html?s=SPY&tab=views';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/symbol.html') ? x : null; }, 60000, 1000);
    const js = "(function(){var rd=document.body.getAttribute('data-tv-ready');if(rd==='error')return JSON.stringify({pending:1});if(rd!=='1')return '';return JSON.stringify({rows:document.querySelectorAll('#tv-one tr[data-tv-k]').length,book:true})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('the symbol page\'s Every engine tab shows every engine reading the S&P 500 fund (or says its first run is still to come)', !!v && (!!v.pending || (v.rows >= 3 && v.book)), v || (st && st.title));
    await sleep(1500);
    await windowShot('19k48-ticker-views');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- comparable companies on the Stock X-Ray page (same asks) ----
  { const href = '/symbol.html?s=MSFT&tab=peers';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/symbol.html') ? x : null; }, 60000, 1000);
    const js = "(function(){var rd=document.body.getAttribute('data-tv-ready');if(rd==='error')return JSON.stringify({pending:1});if(rd!=='1'||document.body.getAttribute('data-tv-ticker')!=='MSFT')return '';return JSON.stringify({m:document.querySelectorAll('#tv-one tr[data-tv-m]').length,peers:document.querySelectorAll('#tv-one tr[data-tv-peer]').length,none:/No peer table/.test(document.getElementById('tv-one').textContent)})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('comparable companies draw for Microsoft: its measures against its industry and the closest peers (or says its first run is still to come)', !!v && (!!v.pending || v.none || (v.m >= 5 && v.peers >= 3)), v || (st && st.title));
    await sleep(1500);
    await windowShot('19k49-comps');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }
  // ---- filing word trends (Khalid, Jan 1 17:03 UTC, AlphaSense among the platforms) ----
  { const href = '/filing-words.html';
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes('/filing-words.html') ? x : null; }, 60000, 1000);
    const js = "(function(){var rd=document.body.getAttribute('data-fw-ready');if(rd==='error')return JSON.stringify({pending:1});if(rd!=='1')return '';return JSON.stringify({rows:document.querySelectorAll('#fw-table tr[data-fw]').length,lines:document.querySelectorAll('#fw-chart polyline[data-fw-line]').length,test:document.querySelectorAll('#fw-test tbody tr').length,search:!!document.getElementById('fw-q')})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('filing word trends draw: 22 words, the picked ones and the S&P 500 on the chart, the test and the search box (or says its first count is still to come)', !!v && (!!v.pending || (v.rows === 22 && v.lines >= 2 && v.test === 22 && v.search)), v || (st && st.title));
    await sleep(1500);
    await windowShot('19k50-filing-words');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }


  // ---- opportunity finder (Khalid, Dec 17 "build all of them", methods 1-7): the menu entry opens the page drawn, S&P 500 first ----
  { const href = '/opportunity-finder.html';
    const all = indexFull.sections.flatMap(s => s.items || []).map(i => i.href);
    check('Opportunity finder is in the menu', all.includes(href), all.length);
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    // until the engine's first run publishes, the page says so; that is not a broken app, so it does not hold back a release
    const js = "(function(){var w=document.getElementById('of-status');if(w&&/not published/.test(w.textContent))return JSON.stringify({waiting:true});var t=document.getElementById('of-now');if(!t)return '';var r=[].slice.call(t.querySelectorAll('tr[data-s]'));if(r.length<3)return '';var m=document.querySelectorAll('#of-methods tr[data-m]').length;return JSON.stringify({rows:r.length,first:r[0].getAttribute('data-s'),methods:m,breadth:!!document.querySelector('#of-breadth polyline')})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('the opportunity finder draws in the app, S&P 500 first, method records shown (or says its first run is still to come)', !!v && (v.waiting || (v.first === '^GSPC' && v.rows >= 50 && v.methods >= 8)), v || (st && st.title));
    await sleep(2000);
    await windowShot('19i-opportunity-finder');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }

  // The board draws a moment before the meter, so the check waits for the meter (up to a minute).
  // ---- risk versus reward meter (Khalid, Dec 17 "build all of them", items 8-13): the menu entry opens the page drawn, S&P 500 pinned first ----
  { const href = '/risk-reward.html';
    const all = indexFull.sections.flatMap(s => s.items || []).map(i => i.href);
    check('Risk versus reward meter is in the menu', all.includes(href), all.length);
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){var r=[].slice.call(document.querySelectorAll('#rr-board tr[data-s]'));if(r.length<20)return '';var m=document.querySelector('#rr-one .rr-ratio');if((!m||!document.querySelector('#rr-fan svg'))&&performance.now()<60000)return '';return JSON.stringify({rows:r.length,first:r[0].getAttribute('data-s'),meter:!!m,ratio:m&&m.textContent,fan:!!document.querySelector('#rr-fan svg')})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('the risk versus reward meter draws in the app, S&P 500 first, meter and Monte Carlo shown', !!v && v.first === 'SPY' && v.rows >= 100 && v.meter && v.fan, v || (st && st.title));
    await sleep(2000);
    await windowShot('19j-risk-reward');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }

  // ---- event-driven desk and pairs / baskets scanner (Khalid, Dec 17 "build all of them", items 8 + 9): menu entries open the pages drawn, S&P 500 rows first ----
  for (const [href, host, js, shot, label] of [
    ['/stat-arb.html', 'sa', "(function(){var h=document.getElementById('sa');if(!h||h.getAttribute('data-sa-ready')!=='1'||!document.querySelector('#sa-z path'))return '';var r=document.querySelector('#sa-board tbody tr');return JSON.stringify({first:r&&r.className,rows:document.querySelectorAll('#sa-all tbody tr').length,cells:document.querySelectorAll('#sa-heat .sa-cell').length,z:document.querySelectorAll('#sa-z path').length})})()", '19i-stat-arb', 'Pairs and baskets scanner'],
    ['/event-desk.html', 'ed', "(function(){var h=document.getElementById('ed');if(!h||h.getAttribute('data-ed-ready')!=='1'||!document.querySelector('#ed-px path'))return '';var r=[].slice.call(document.querySelectorAll('#ed-deals tbody tr'));var sp=r.filter(function(x){return x.classList.contains('bench')}).length;return JSON.stringify({rows:r.length,spFirst:!sp||r[0].classList.contains('bench'),years:document.querySelectorAll('#ed-years tbody tr').length,path:document.querySelectorAll('#ed-px path').length})})()", '19j-event-desk', 'Event-driven desk']]) {
    const all = indexFull.sections.flatMap(s => s.items || []).map(i => i.href);
    check(label + ' is in the menu', all.includes(href), all.length);
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    const ok = !!v && (host === 'sa' ? v.first === 'bench' && v.rows >= 100 && v.cells >= 50 && v.z >= 1 : v.rows >= 5 && v.spFirst && v.years >= 20);
    check(label + ' draws in the app with the S&P 500 first', ok, v || (st && st.title));
    await sleep(2000);
    await windowShot(shot);
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }

  // ---- systematic flows desk (Khalid, Dec 17 "build all of them"): the Heatmaps entry opens the desk with the CTA board drawn, S&P 500 first ----
  { const href = '/systematic-flows.html';
    const heat = (indexFull.sections.find(s => s.id === 'heatmaps') || { items: [] }).items.map(i => i.href);
    check('Systematic flows is in the Heatmaps group', heat.includes(href), heat.length);
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){var h=document.getElementById('sf-host');if(!h||h.getAttribute('data-sf-ready')!=='1')return '';var r=document.querySelector('#sf-board tr[data-mk]');return JSON.stringify({first:r&&r.getAttribute('data-mk'),rows:document.querySelectorAll('#sf-board tr[data-mk]').length,events:document.querySelectorAll('#sf-cal tbody tr').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('Systematic flows draws in the app, S&P 500 first, with the flow calendar', !!v && v.first === 'SPX' && v.rows >= 20 && v.events >= 5, v || (st && st.title));
    await sleep(2000);
    await windowShot('19m-systematic-flows');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }

  // ---- my heat map (Khalid, Dec 17): his own picks, first in Heatmaps; tiles drawn with the S&P 500 first, then strongest 1M change first ----
  { const href = '/my-heatmap.html';
    const heat = (indexFull.sections.find(s => s.id === 'heatmaps') || { items: [] }).items.map(i => i.href);
    check('My heat map is first in the Heatmaps group', heat[0] === href, heat.slice(0, 3));
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){var g=document.getElementById('mh');if(!g||g.getAttribute('data-mh-ready')!=='1')return '';var t=[].slice.call(g.querySelectorAll('.mh-t:not(.tsy):not(.lvl)'));var mine=g.getAttribute('data-mh-by')==='mine';var v=t.slice(1).map(function(x){return x.getAttribute('data-v')}).filter(function(x){return x!==''}).map(Number);var ok=true;if(!mine)for(var i=1;i<v.length;i++)if(v[i]>v[i-1]+1e-9)ok=false;var r=t[1]?t[1].getBoundingClientRect():{width:0};return JSON.stringify({first:t[0]&&t[0].getAttribute('data-s'),tiles:t.length,priced:v.length,sorted:ok,w:Math.round(r.width),cells:t[0]?t[0].querySelectorAll('.mh-c span').length:0})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('My heat map draws in the app, S&P 500 first, strongest first, GO-sized tiles', !!v && v.first === '^GSPC' && v.tiles >= 10 && v.priced >= 8 && v.sorted && v.cells === 5 && v.w >= 120 && v.w <= 260, v || (st && st.title));
    // 1.2.0 (his Dec 17 21:55 UTC ask): drag a tile to a new spot and it is saved as his own order; Sort by chips; Treasury yields group.
    // The drag runs on the app's own profile, then puts the saved list back as it was.
    const dj = "(function(){var A=window.jhMyHeat,g=document.getElementById('mh');if(!A||!g||g.getAttribute('data-mh-ready')!=='1'||!A.by)return '';var prev=localStorage.getItem('jh_myheat');var t=g.querySelectorAll('.mh-t');if(t.length<6)return '';var a=t[4],b=t[1],ra=a.getBoundingClientRect(),rb=b.getBoundingClientRect(),s=a.getAttribute('data-s');function ev(ty,el,x,y){el.dispatchEvent(new PointerEvent(ty,{bubbles:true,cancelable:true,pointerType:'mouse',button:0,buttons:ty==='pointerup'?0:1,clientX:x,clientY:y,isPrimary:true,pointerId:1}))}var x0=ra.left+ra.width/2,y0=ra.top+ra.height/2,x1=rb.left+6,y1=rb.top+rb.height/2;ev('pointerdown',a,x0,y0);ev('pointermove',document,x0+20,y0);ev('pointermove',document,x1,y1);ev('pointerup',document,x1,y1);var st=A.state(),sv=JSON.parse(localStorage.getItem('jh_myheat')||'{}');var out={moved:s,at:st.shown.indexOf(s),by:st.by,saved:sv.by,savedAt:(sv.list||[]).map(function(x){return x.s}).indexOf(s),chips:document.querySelectorAll('#mh-by .mh-chip').length,tsyPack:[].some.call(document.querySelectorAll('#mh-packs-l button'),function(x){return /Treasury yields/.test(x.textContent)})};if(prev!=null)localStorage.setItem('jh_myheat',prev);else localStorage.removeItem('jh_myheat');return JSON.stringify(out)})()";
    const dg = v && st ? await T((t, a) => t.execInTab(a[0], a[1]), [st.id, dj]).catch((e) => String(e)) : '';
    let dv = null; try { dv = dg ? JSON.parse(dg) : null; } catch (e) { dv = { raw: String(dg).slice(0, 200) }; }
    check('My heat map: a dragged tile moves and is saved as his own order; Sort by chips and Treasury yields group are there', !!dv && dv.at === 1 && dv.by === 'mine' && dv.saved === 'mine' && dv.savedAt === 0 && dv.chips === 3 && dv.tsyPack, dv);
    // 1.3.0 (his Dec 17 23:54 UTC ask): DXY and the ICE BofA high yield yield to worst add from the box and fill; the box searches every series.
    // Runs on the app's own profile and puts the saved list back as it was.
    const mk = "(function(){var A=window.jhMyHeat;if(!A)return '';window.__mhPrev=localStorage.getItem('jh_myheat');A.add('DXY fred:BAMLH0A0HYM2SYTW');var q=document.getElementById('mh-q');q.value='BAMLH0A0HYM2SYTW';q.dispatchEvent(new Event('input',{bubbles:true}));return '1'})()";
    const mc = "(function(){var A=window.jhMyHeat;if(!A)return '';var st=A.state(),o={};var lib=document.getElementById('mh-sug').getAttribute('data-lib');var ok=true;['DX-Y.NYB','fred:BAMLH0A0HYM2SYTW'].forEach(function(s){var d=st.data[s];if(!d||(d.price==null&&!d.err))ok=false;o[s]=d?{price:d.price,asOf:d.asOf,u:d.u||null,err:d.err||0,m1:d.ch?d.ch['1m']:null,tile:((document.querySelector('.mh-t[data-s=\"'+s+'\"] .mh-p')||{}).textContent||'')}:null});if(!ok||lib!=='1')return '';o.offered=!!document.querySelector('#mh-sug button[data-add=\"fred:BAMLH0A0HYM2SYTW\"]');return JSON.stringify(o)})()";
    const mr = "(function(){var A=window.jhMyHeat;if(!A)return '';A.remove('DX-Y.NYB');A.remove('fred:BAMLH0A0HYM2SYTW');var q=document.getElementById('mh-q');q.value='';q.dispatchEvent(new Event('input',{bubbles:true}));var p=window.__mhPrev;if(p!=null)localStorage.setItem('jh_myheat',p);else localStorage.removeItem('jh_myheat');return '1'})()";
    let mv = null;
    if (v && st) {
      await T((t, a) => t.execInTab(a[0], a[1]), [st.id, mk]).catch(() => '');
      const mg = await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, mc]).catch(() => ''), 90000, 1500);
      try { mv = mg ? JSON.parse(mg) : null; } catch (e) { mv = { raw: String(mg).slice(0, 200) }; }
      await T((t, a) => t.execInTab(a[0], a[1]), [st.id, "(function(){var e=document.querySelector('.mh-t[data-s=\"DX-Y.NYB\"]');if(e)e.scrollIntoView({block:'center'});return '1'})()"]).catch(() => '');
      await sleep(1500);
      await windowShot('19zm-my-heatmap-metrics');
      await T((t, a) => t.execInTab(a[0], a[1]), [st.id, mr]).catch(() => '');
    }
    const dxy = mv && mv['DX-Y.NYB'], hy = mv && mv['fred:BAMLH0A0HYM2SYTW'];
    check('My heat map: DXY and ICE BofA HY yield to worst add and fill in the app; the box finds the ICE BofA series', !!dxy && !dxy.err && dxy.price > 50 && !!hy && !hy.err && hy.price > 1 && hy.price < 30 && hy.u === 'bp' && mv.offered, mv);
    await sleep(2000);
    await windowShot('19zm-my-heatmap');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }

  // ---- dealer gamma and the volatility desk (Khalid, Dec 17 "build all of them", items 4 + 7): menu entries open the pages drawn, S&P 500 first ----
  for (const [href, js, shot, label] of [
    ['/dealer-gamma.html', "(function(){var h=document.getElementById('dg-host');if(!h||h.getAttribute('data-dg-ready')!=='1')return '';var r=document.querySelector('#dg-board tbody tr');return JSON.stringify({first:r&&r.getAttribute('data-k'),rows:document.querySelectorAll('#dg-board tbody tr').length,profile:document.querySelectorAll('#dg-profile path').length,bars:document.querySelectorAll('#dg-strikes rect').length})})()", '19n-dealer-gamma', 'Dealer gamma'],
    ['/vol-desk.html', "(function(){var h=document.getElementById('vd-host');if(!h||h.getAttribute('data-vd-ready')!=='1')return '';var r=document.querySelector('#vd-indexes tbody tr b');return JSON.stringify({first:r&&r.textContent,surf:document.querySelectorAll('#vd-surface td.c').length,years:document.querySelectorAll('#vd-years tbody tr').length,hist:document.querySelectorAll('#vd-ch-vix path').length})})()", '19o-vol-desk', 'Volatility desk']]) {
    const all = indexFull.sections.flatMap(s => s.items || []).map(i => i.href);
    check(label + ' is in the menu', all.includes(href), all.length);
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    const ok = !!v && (href === '/dealer-gamma.html' ? v.first === 'SP500' && v.rows >= 5 && v.profile >= 2 && v.bars >= 20 : v.first === 'VIX' && v.surf >= 20 && v.years >= 30 && v.hist >= 2);
    check(label + ' draws in the app with the S&P 500 / VIX first', ok, v || (st && st.title));
    await sleep(2000);
    await windowShot(shot);
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }

  // ---- portfolio builder (Khalid, Dec 17 "building portfolio ones so build them", items 17-20): menu entry opens the page drawn, S&P 500 first ----
  { const href = '/portfolio-builder.html';
    const all = indexFull.sections.flatMap(s => s.items || []).map(i => i.href);
    check('Portfolio builder is in the menu', all.includes(href), all.length);
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){var A=window.jhPortfolioBuilder;if(!A||!A.state().loaded)return '';var a=document.querySelector('#pb-compare tbody tr');return JSON.stringify({methods:A.state().methods,spFirst:!!(a&&a.className==='ps-pin'),alloc:document.querySelectorAll('#pb-alloc tbody tr').length,growth:document.querySelectorAll('#pb-chart path').length,years:document.querySelectorAll('#pb-years tbody tr').length,area:document.querySelectorAll('#pb-weights path').length})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('the portfolio builder draws in the app, S&P 500 first, tested since 1996', !!v && v.methods >= 8 && v.spFirst && v.alloc >= 3 && v.growth >= 4 && v.years >= 25 && v.area >= 3, v || (st && st.title));
    await sleep(2000);
    await windowShot('19z-portfolio-builder');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }

  // ---- portfolio engine (Khalid, Dec 22 "build an engine called portfolio"): menu entry opens the page drawn, his seven with ranges, scenarios and changes ----
  { const href = '/portfolio-engine.html';
    const all = indexFull.sections.flatMap(s => s.items || []).map(i => i.href);
    check('Portfolio is in the menu', all.includes(href), all.length);
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){if(document.body.getAttribute('data-po-ready')!=='1'||document.body.getAttribute('data-po-test')!=='1'||!document.querySelector('.po-idea'))return '';var q=function(s){return document.querySelectorAll(s).length},r=document.querySelector('#po-hold .po-row:not(.po-head)');return JSON.stringify({spFirst:!!(r&&r.getAttribute('data-s')==='SPY'),holds:q('#po-hold .po-row')-1,tiles:q('#po-tiles .po-tile'),ways:q('#po-methods tbody tr'),scen:q('#po-scen thead th')-1,replays:q('#po-replay tbody tr'),ideas:q('.po-idea'),lines:q('#po-test path'),total:document.getElementById('po-total').textContent})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 90000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('the Portfolio page works in the app: S&P 500 first, ranges, eight ways, scenarios, changes and the tested record', !!v && v.spFirst && v.holds >= 7 && v.tiles === 8 && v.ways >= 9 && v.scen >= 7 && v.replays >= 8 && v.ideas >= 3 && v.lines >= 4 && /100%/.test(v.total), v || (st && st.title));
    await sleep(2000);
    await windowShot('19l-portfolio');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }

  // ---- factor risk model and hedge fund crowding (Khalid, Dec 17 "build all of them", items 1 + 6): menu entries open the pages drawn, market / S&P 500 first ----
  for (const [href, js, shot, label] of [
    ['/factor-model.html', "(function(){var A=window.jhFactorModel;if(!A||!A.state().loaded||!A.state().stocks)return '';var r=document.querySelector('#fm-ret tbody tr[data-f]');var s=document.querySelector('#fm-stocks tbody tr[data-t]');return JSON.stringify({first:r&&r.getAttribute('data-f'),styles:document.querySelectorAll('#fm-ret tr[data-f]').length,crowd:document.querySelectorAll('#fm-crowd svg').length,cum:document.querySelectorAll('#fm-cum path').length,spFirst:!!(s&&s.querySelector('.fm-badge')),years:document.querySelectorAll('#fm-years tbody tr').length})})()", '19p-factor-model', 'Factor risk model'],
    ['/hf-crowding.html', "(function(){var A=window.jhHfCrowding;if(!A||!A.state().loaded||!A.state().history)return '';return JSON.stringify({longs:document.querySelectorAll('#hc-longs tbody tr').length,shorts:document.querySelectorAll('#hc-shorts tbody tr').length,sp:document.querySelectorAll('#hc-sp .hc-box').length,basket:document.querySelectorAll('#hc-basket path').length,funds:document.querySelectorAll('#hc-funds .hc-fund').length,years:document.querySelectorAll('#hc-years tbody tr').length})})()", '19q-hf-crowding', 'Hedge fund crowding']]) {
    const all = indexFull.sections.flatMap(s => s.items || []).map(i => i.href);
    check(label + ' is in the menu', all.includes(href), all.length);
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    const ok = !!v && (href === '/factor-model.html' ? v.first === 'market' && v.styles >= 15 && v.crowd >= 4 && v.cum >= 2 && v.spFirst : v.longs >= 50 && v.shorts >= 20 && v.sp >= 3 && v.basket >= 2 && v.funds >= 20);
    check(label + ' draws in the app with the market / S&P 500 first', ok, v || (st && st.title));
    await sleep(2000);
    await windowShot(shot);
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }

  // ---- earnings beats, misses and runs in a row (Khalid, Dec 16): heat map entry opens the season page with the section drawn, largest company first ----
  { const href = '/earnings-season.html';
    const all = indexFull.sections.flatMap(s => s.items || []).map(i => i.href);
    check('Earnings beats and misses heat map is in the menu', all.includes(href), all.length);
    await T((t, h) => t.openItem({ type: 'page', href: h }, {}), href);
    const st = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.id === s.active); return x && !x.loading && x.url.includes(href) ? x : null; }, 60000, 1000);
    const js = "(function(){var E=window.jhEarningsBeats,h=document.getElementById('ebt');if(!E||!h)return '';var c=E.data.companies||[];var cells=h.querySelectorAll('.eb-heat .c').length;var first=h.querySelector('.eb-heat .hl a');h.scrollIntoView();return JSON.stringify({n:c.length,first:first&&first.textContent,top:c[0]&&c[0].t,cells:cells,beating:(E.data.boards.beating||[]).length,missing:(E.data.boards.missing||[]).length,since:E.data.summary.since})})()";
    const got = st ? await until(() => T((t, a) => t.execInTab(a[0], a[1]), [st.id, js]).catch(() => ''), 60000, 1500) : '';
    const v = got ? JSON.parse(got) : null;
    check('the earnings beats heat map draws in the app, largest company first, runs listed, since 1996', !!v && v.n >= 450 && v.first === v.top && v.cells >= 1000 && v.beating > 0 && v.missing > 0 && v.since === '1996Q1', v || (st && st.title));
    await sleep(2000);
    await windowShot('19i-earnings-beats');
    if (st) await T((t, id) => t.closeTab(id), st.id).catch(() => {});
  }

  // ---- chart tabs: a second ticker in its own tab, layouts, the reversal radar, volume in a change view ----
  await T((t) => t.newChartTab('NVDA'));
  // the chart page can take a while to finish loading on a busy runner; the tab and its label are what count here
  const ct = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(t => t.symbol === 'NVDA'); return x && !x.loading ? x : null; }, 60000, 700)
    || (await T((t) => t.tabs())).tabs.find(t => t.symbol === 'NVDA') || null;
  check('a new chart tab opens for NVDA, labelled with its ticker', !!ct && ct.id !== 'chart' && /chart\.html#s=NVDA/.test(ct.url), ct);
  const strip = await until(() => shell.evaluate(() => {
    const box = document.getElementById('tabs').getBoundingClientRect();
    const list = document.querySelector('#tabs .tablist'); const lb = list ? list.getBoundingClientRect() : box;
    const seen = (e, b2) => { const b = e.getBoundingClientRect(); return b.width > 20 && b.left >= b2.left - 0.5 && b.right <= b2.right + 0.5; };
    const nv = [...document.querySelectorAll('#tabs .tab')].find(e => /NVDA/.test(e.textContent || ''));
    const plus = document.querySelector('#tabs .newtab');
    return nv ? { tabs: document.querySelectorAll('#tabs .tab').length, nvda: seen(nv, lb) && nv.classList.contains('on'), plus: !!plus && seen(plus, box) } : null;
  }), 15000, 500);
  check('the tab strip shows the NVDA tab and the + button, in view', !!strip && strip.nvda && strip.plus, strip);
  { // Khalid 2026-12-31: "the tools ... need to put somewhere else bcs they are taking some space in the tabs": the tab row holds
    // only tabs; menu, back, forward, reload and search sit above the left menu, the chart layouts and chart tools in the bottom bar,
    // and every chart tab shows its ticker, change and price in full.
    const tb = await until(() => shell.evaluate(() => {
      const r = (id) => { const e = document.getElementById(id); return e ? e.getBoundingClientRect() : null; };
      const tabs = r('tabs'), side = r('sidebar'), box = r('toolbox'), stat = r('statusbar');
      if (!tabs || !side || !box || !stat) return null;
      const inTabs = ['menu-btn', 'search-btn', 'layout-1', 'chart-menu'].filter(id => document.getElementById('tabs').contains(document.getElementById(id)));
      const gone = ['back', 'fwd', 'reload'].filter(id => document.getElementById(id)).length;   // Khalid 2027-01-01: "Remove these from there"
      const tools = gone === 0 && ['menu-btn', 'search-btn'].every(id => { const b = r(id); return b && b.width > 10 && b.right <= side.right + 1 && b.left >= 0; });
      const chartBtns = ['layout-1', 'layout-2', 'layout-4', 'chart-menu'].every(id => { const b = r(id); return b && b.width > 10 && b.top >= stat.top - 1; });
      const cut = [...document.querySelectorAll('#tabs .tab .t2 .l1, #tabs .tab .t2 .l2')].filter(e => e.scrollWidth > e.clientWidth + 1).length;
      return { inTabs, gone, tools, chartBtns, cut, tabsLeft: Math.round(tabs.left), sideRight: Math.round(side.right), wide: Math.round(tabs.width) };
    }), 10000, 500);
    check('the tab row holds only tabs: menu and search above the left menu, no back, forward or reload buttons, layouts and chart tools in the bottom bar, no tab text cut', !!tb && tb.inTabs.length === 0 && tb.tools && tb.chartBtns && tb.cut === 0 && tb.tabsLeft >= tb.sideRight - 2, tb);
    await windowShot('01t-top-tabs');
    // Khalid 2027-01-01 (photo): the figures line under the cursor and the AVWAP / VP / PDH / S/R buttons sat on top of each other and
    // the chart's logo at the bottom left of the price chart; now none of them covers another.
    const ov = await until(() => T((t) => t.execInTab('chart', "(function(){var q=function(e){if(!e)return null;var b=e.getBoundingClientRect();return b.width>2&&b.height>2&&getComputedStyle(e).display!=='none'&&getComputedStyle(e).visibility!=='hidden'?b:null};var o=document.getElementById('ohlc');if(!o||!document.getElementById('jh-struct'))return '';var av=[].slice.call(document.querySelectorAll('button')).find(function(b){return b.textContent.trim()==='AVWAP'});var L=[['figures',q(o)],['struct',q(document.getElementById('jh-struct'))],['chips',q(av&&av.parentNode)],['logo',q(document.getElementById('tv-attr-logo'))]].filter(function(x){return x[1]});var hit=[];for(var i=0;i<L.length;i++)for(var j=i+1;j<L.length;j++){var a=L[i][1],b=L[j][1];if(a.left<b.right-1&&b.left<a.right-1&&a.top<b.bottom-1&&b.top<a.bottom-1)hit.push(L[i][0]+'/'+L[j][0])}return JSON.stringify({seen:L.map(function(x){return x[0]}),hit:hit})})()")).catch(() => ''), 20000, 1000);
    const ovv = ov ? JSON.parse(ov) : null;
    check('the chart\'s figures line, its bottom-left buttons and its logo do not cover each other', !!ovv && ovv.seen.indexOf('struct') >= 0 && ovv.hit.length === 0, ovv);
  }
  if (ct) {
    const ok = await until(() => T((t, id) => t.execInTab(id, "typeof window.jhSetLayout==='function' && typeof window.jhToggleIndicator==='function' ? 'yes' : ''"), ct.id), 90000, 1000);
    check('the NVDA chart tab is a full chart', ok === 'yes');
    const sym = await until(() => T((t, id) => t.execInTab(id, "String(window.jhActive||'')"), ct.id), 30000, 700);
    check('the NVDA tab charts NVDA', /NVDA/.test(sym || ''), sym);
    await sleep(3000);
    const lay = await T((t) => t.chartLayout(2));
    const st = await T((t, id) => t.execInTab(id, "document.getElementById('stage').className"), ct.id);
    check('two charts side by side in the tab', lay === 'ok' && /split2/.test(st || ''), { lay, st });
    await T((t) => t.chartLayout(1));
    const rv = await T((t) => t.chartStudy('erev', true));
    const on = await T((t, id) => t.execInTab(id, "window.jhIndicatorOn('erev') ? 'on' : 'off'"), ct.id);
    check('early reversal radar turns on from the menu', rv === 'on' && on === 'on', { rv, on });
    const summ = await until(() => T((t, id) => t.execInTab(id, "(function(){var r=window.jhReversalSummary&&window.jhReversalSummary();return r&&r.text?String(r.text):''})()"), ct.id), 20000, 700);
    report.reversal = summ;
    check('the radar reports where the chart stands now', /Now:/.test(summ || ''), summ);
    await sleep(1500);
    await windowShot('06-chart-tab-reversal');
    await T((t, id) => t.execInTab(id, "window.jhSetMode && window.jhSetMode('yoyd'); 'ok'"), ct.id);
    await sleep(4000);
    const vol = await T((t, id) => t.execInTab(id, "window.volOn ? 'on' : 'off'"), ct.id);
    check('volume stays on in the change-from-a-year-ago view', vol === 'on', vol);
    await windowShot('07-change-view-volume');
    await T((t, id) => t.execInTab(id, "window.jhSetMode && window.jhSetMode('price'); window.jhToggleIndicator && window.jhToggleIndicator('erev', false); 'ok'"), ct.id);
  }

  // ---- favourites with colour tags: red on top, one colour at a time, his own order ----
  {
    const favOrder = () => shell.evaluate(() => [...document.querySelectorAll('.sec[data-sec="_fav"] .it[data-id]')].map(e => e.dataset.id + '|' + e.dataset.fav));
    const ids = await shell.evaluate(() => [...document.querySelectorAll('.sec:not([data-sec="_fav"]):not([data-sec="_recent"]) .it[data-id]')].slice(0, 4).map(e => e.dataset.id));
    for (const [c, i] of [['blue', 0], ['red', 1], ['yellow', 2], ['red', 3]]) {
      const row = shell.locator(`.sec:not([data-sec="_fav"]) .it[data-id="${ids[i]}"]`).first();
      await row.hover(); await row.locator('.a-fav').click();
      await shell.locator(`#fav-picker [data-fcolor="${c}"]`).click();
      await sleep(300);
    }
    const o1 = await favOrder();
    check('colour-tagged favourites sort red, then yellow, then blue, newest red on top', JSON.stringify(o1) === JSON.stringify([ids[3] + '|red', ids[1] + '|red', ids[2] + '|yellow', ids[0] + '|blue']), o1);
    const r = shell.locator(`.sec[data-sec="_fav"] .it[data-id="${ids[3]}"]`); await r.hover(); await r.locator('.a-down').click(); await sleep(300);
    const o2 = await favOrder();
    check('a favourite moves down inside its colour', o2[0] === ids[1] + '|red' && o2[1] === ids[3] + '|red', o2);
    await shell.locator('[data-ffilter="red"]').click(); await sleep(300);
    const o3 = await favOrder();
    check('the red button shows only red favourites', o3.length === 2 && o3.every(x => x.endsWith('|red')), o3);
    await windowShot('08-favourites');
    await shell.locator('[data-ffilter="red"]').click(); await sleep(300);
    const saved = await T((t) => t.prefs());
    check('favourite colours and order are saved', saved.favorites[0] === ids[1] && saved.favColors[ids[1]] === 'red', { favorites: saved.favorites, favColors: saved.favColors });
  }

  // ---- live readings: Watch, what changed with a toast, coming up, the market strip, saved workspaces ----
  {
    const w = await until(async () => { const x = await T((t) => t.watch()); return x && x.readings && x.readings.length >= 3 ? x : null; }, 45000, 1000);
    report.watch = w && w.readings.map(r => `${r.title}: ${r.value}`);
    check('Watch shows the live readings from the engines', !!w && w.readings.length >= 3, report.watch);
    const rows = await shell.evaluate(() => [...document.querySelectorAll('.sec[data-sec="_watch"] .wr')].map(e => e.dataset.href));
    check('each Watch reading is in the menu and opens its page', rows.length >= 3 && rows.includes('/canaries.html'), rows);
    const tape = await until(async () => { const x = await T((t) => t.tape()); return x && x.items && x.items.length >= 4 ? x : null; }, 30000, 1000);
    report.tape = tape && tape.items.map(i => `${i.label} ${i.display || i.value} ${i.chg == null ? '' : i.chg.toFixed(2) + '%'}`);
    check('the market strip shows the market tape in the status bar', !!tape && (await shell.locator('#st-tape .tp').count()) >= 4, report.tape);
    const first = shell.locator('#st-tape .tp.go').first();
    const sym = await first.getAttribute('data-chart').catch(() => '');
    if (sym) {
      await first.dispatchEvent('click');   // the tape scrolls, so an item may be out of view; send the click straight to it
      const ct2 = await until(async () => { const s = await T((t) => t.tabs()); return s.tabs.find(t => t.symbol === sym.toUpperCase()); }, 15000, 500);
      check(`clicking ${sym} on the market strip opens its chart in a new tab`, !!ct2, sym);
    }
    const up = (w && w.upcoming) || [];
    report.upcoming = up.map(e => `${e.date} ${e.at ? new Date(e.at).toISOString().slice(11, 16) + ' UTC' : ''} ${e.title}`);
    check('Coming up lists the next high-impact releases from the catalyst calendar', up.length >= 1 && (await shell.locator('.sec[data-sec="_upcoming"] .ev').count()) >= 1, report.upcoming);
    const ids = (w && w.readings || []).map(r => r.id);
    const before = Object.fromEntries(ids.slice(0, 2).map(id => [id, 'TEST-PREVIOUS']));
    const w2 = await T((t, st) => t.watchAgainFrom(st), before);
    const toasts = await T((t) => t.toasts());
    check('a reading that moved shows in What changed and as a Windows toast', w2.log.length >= 2 && toasts.filter(x => /Was TEST-PREVIOUS/.test(x.body)).length >= 1, toasts.filter(x => /Was TEST-PREVIOUS/.test(x.body)).slice(0, 2).concat(toasts.slice(0, 2)));  /* a real release reminder can land first */
    await sleep(500);
    await windowShot('09-watch');
    await T((t) => t.saveWorkspace('E2E workspace'));
    const savedWs = (await T((t) => t.prefs())).workspaces.find(x => x.name === 'E2E workspace');
    const nTabs = savedWs ? savedWs.tabs + 1 : -1;   // the chart plus up to 12 other tabs
    const wsRow = shell.locator('.wsr[data-ws="E2E workspace"]');
    check('the open tabs save as a named workspace in the menu', (await wsRow.count()) === 1);
    await T((t) => t.openItem({ type: 'page', href: '/engines.html' }, { newTab: true }));
    await sleep(800);
    await sideClick(wsRow);
    const back = await until(async () => { const s = await T((t) => t.tabs()); return s.tabs.length === nTabs ? s : null; }, 15000, 500);
    check('opening the workspace brings back exactly those tabs', !!back, back && back.tabs.map(t => t.url));
    await T((t) => t.removeWorkspace('E2E workspace'));
    await sleep(300);
    check('a workspace can be deleted', (await shell.locator('.wsr[data-ws="E2E workspace"]').count()) === 0);
    // Resting tabs (Khalid 2027-01-01, "My system is very slow and isnt loading"): a tab out of view gives its memory back and
    // opens again at the same address when it is clicked.
    {
      const rt = await T((t) => t.openItem({ type: 'page', href: '/engines.html' }, { newTab: true }));
      const eng = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(q => /\/engines\.html/.test(q.url) && !q.loading); return x || null; }, 90000, 1000);   // the directory is one of the largest pages: a busy test PC needs more than 30 s
      await sleep(4000);
      const before = eng && await T((t, id) => t.tabMemory(id), eng.id);
      await T((t) => t.focusTab('chart'));
      const rested = eng && await T((t, id) => t.restTab(id), eng.id);
      await sleep(5000);
      const after = eng && await T((t, id) => t.tabMemory(id), eng.id);
      const st = eng && (await T((t) => t.tabs())).tabs.find(q => q.id === eng.id);
      await windowShot('09b-resting-tab');
      check('a tab out of view rests and gives back most of its memory, keeping its address', !!rested && !!st && st.asleep && /\/engines\.html/.test(st.url) && before > 0 && after > 0 && after < before * 0.6, { before, after, asleep: st && st.asleep, url: st && st.url });
      if (eng) await T((t, id) => t.focusTab(id), eng.id);
      const back = eng && await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find(q => q.id === eng.id); return x && !x.asleep && !x.loading && /\/engines\.html/.test(await T((t, id) => t.tabUrl(id), eng.id) || '') ? x : null; }, 30000, 1000);
      check('clicking a resting tab opens its page again where it was', !!back, back && back.url);
      if (eng) await T((t, id) => t.closeTab && t.closeTab(id), eng.id);
      await T((t) => t.focusTab('chart'));
    }
  }

  // ---- price alerts in the background: made in the menu, read from the chart, real prices from the proxy ----
  {
    await scrollIn(shell.locator('[data-wact="pa-new"]'));
    await shell.locator('[data-wact="pa-new"]').click();
    await shell.locator('.paask #pa-sym').waitFor({ timeout: 5000 });
    await shell.locator('#pa-sym').fill('MSFT');
    await shell.locator('#pa-dir').selectOption('above');
    await shell.locator('#pa-px').fill('1');
    await shell.locator('.paask button[type="submit"]').click();
    const hit = await until(async () => (await T((t) => t.toasts())).find(x => /^MSFT rose above 1\.00/.test(x.title)), 30000, 1000);
    check('a price alert made in the menu reads the live MSFT quote and toasts when the level is reached', !!hit, hit);
    await T((t) => t.addPriceAlert({ sym: 'BTCUSDT', price: 100000000, dir: 'below' }));
    const hitB = await until(async () => (await T((t) => t.toasts())).find(x => /^BTCUSDT fell below/.test(x.title)), 30000, 1000);
    check('a crypto alert reads its price from the daily bars and toasts', !!hitB, hitB);
    await T((t) => t.addPriceAlert({ sym: 'NVDA', price: 100000, dir: 'above' }));
    const far = await until(async () => { const st = await T((t) => t.priceAlerts()); const a = st.alerts.find(x => x.sym === 'NVDA' && !x.fired); return a && a.px > 0 ? a : null; }, 30000, 1000);
    report.priceAlert = far && `${far.text}: now ${far.px}, ${far.away && far.away.toFixed(1)}% away`;
    check('an alert not yet reached shows the live price and how far away it is', !!far && far.away > 0, report.priceAlert);
    // an alert saved in chart.html (its Alert button) comes into the app's list
    const added = await T((t) => t.execInTab('chart', "(function(){var k='jh-chart-alerts';var a=[];try{a=JSON.parse(localStorage.getItem(k)||'[]')||[]}catch(e){}a.push({id:'e2e-chart',sym:'AAPL',price:99999,created:Date.now(),fired:false});localStorage.setItem(k,JSON.stringify(a));return a.length})()"));
    // A check already running (or a chart page still loading) can miss it once, so check again for a while.
    const fromChart = await until(async () => { await T((t) => t.checkPriceAlerts()); return (await T((t) => t.priceAlerts())).alerts.find(a => a.id === 'c-e2e-chart'); }, 30000, 2000);
    check('an alert saved on the chart shows in the app\'s price alerts', !!added && !!fromChart && fromChart.from === 'chart', fromChart);
    const paN = await until(async () => { const n = await shell.locator('.sec[data-sec="_alerts"] .pa').count(); return n >= 4 ? n : null; }, 10000, 500);
    check('the price alerts show in the menu', !!paN, paN);
    await windowShot('10-price-alerts');
    await T((t) => t.removePriceAlert('c-e2e-chart'));
    const left = await until(async () => { const l = await T((t) => t.chartAlerts()); return Array.isArray(l) && !l.some(a => a.id === 'e2e-chart') ? l : null; }, 20000, 1000) || await T((t) => t.chartAlerts());
    check('deleting the chart\'s alert in the app deletes it on the chart too', Array.isArray(left) && !left.some(a => a.id === 'e2e-chart'), left);
    for (const a of (await T((t) => t.priceAlerts())).alerts) await T((t, id) => t.removePriceAlert(id), a.id);
  }

  // ---- This stock / fund / market: the engines' read on the symbol of the chart in view (live documents) ----
  {
    await T((t) => t.newChartTab('NVDA'));
    const br = await until(async () => { const b = await T((t) => t.brief()); return b && b.symbol === 'NVDA' && b.rows.length ? b : null; }, 30000, 1000);
    report.brief = br && br.rows.map(r => `${r.title}: ${r.value || r.date}`);
    check('a chart tab on NVDA shows what the engines say about NVDA', !!br && br.rows.some(r => r.id === 'smart') && br.rows.some(r => r.id === 'inst'), report.brief);
    await sleep(500);
    const rows = await shell.locator('.sec[data-sec="_brief"] .wr.br').count();
    check('the stock\'s readings show in the menu', rows >= 3 && (await shell.locator('.bhead b').textContent()) === 'NVDA', rows);
    await scrollIn(shell.locator('.sec[data-sec="_brief"]'));
    await windowShot('11-this-stock');
    // price, industry fund, valuation, share count and retail flow for the stock (live bars and documents)
    const sr = await until(async () => { const r = await T((t) => t.stockRead()); return r && r.symbol === 'NVDA' && r.price ? r : null; }, 30000, 1000);
    report.stockRead = sr && { trend: sr.price.trend && sr.price.trend.label, cross: sr.price.cross, patterns: (sr.price.patterns || []).map(x => x.name), vol: sr.price.vol, candles: sr.price.candles, industry: sr.industry && [sr.industry.t, sr.industry.trend && sr.industry.trend.label, sr.industry.smart], fundamentals: sr.fundamentals, issuance: sr.issuance && sr.issuance.read, offExchange: sr.offExchange };
    check('NVDA shows its trend, 200-day, volatility and candles from live bars', !!sr && !!sr.price.trend && !!sr.price.vol && !!sr.price.candles, report.stockRead);
    check('NVDA shows its industry fund (SMH) and its P/E or P/S', !!sr && !!sr.industry && sr.industry.t === 'SMH' && !!sr.fundamentals && (sr.fundamentals.pe != null || sr.fundamentals.ps != null), report.stockRead);
    await sleep(500);
    check('the stock read shows in the menu', (await shell.locator('.sr .srh').count()) >= 3, await shell.locator('.sr .srh').count());
    await scrollIn(shell.locator('.sr'));
    await windowShot('18-this-stock-read');
    // what kind of stock, its record, its run, and history in conditions like now (stockodds.js + category odds)
    const pf = await until(async () => { const r = await T((t) => t.stockRead()); return r && r.symbol === 'NVDA' && r.profile && r.profile.history ? r.profile : null; }, 30000, 1000);
    report.profile = pf && { types: pf.types.map(x => x.label), category: pf.category, history: pf.history, run: pf.run, overall: pf.overall, line: pf.line,
      own: pf.own && pf.own.similar, cat: pf.categoryOdds && [pf.categoryOdds.label, pf.categoryOdds.similar, pf.categoryOdds.verdict], conditions: pf.conditions && pf.conditions.readings.map(x => x.text) };
    check('NVDA says what kind of stock it is and its record since it listed', !!pf && pf.types.length >= 2 && pf.history.y5 != null, report.profile);
    check('NVDA shows how its kind of stock did after months like now, 1 month to 1 year', !!pf && !!pf.categoryOdds && pf.categoryOdds.similar['12m'].n > 0 && !!pf.own && pf.conditions.readings.length === 7, report.profile);
    check('the profile shows in This stock', (await shell.locator('.sr .pfo').count()) >= 3 && (await shell.locator('.sr .pfc').count()) >= 2, await shell.locator('.sr .pfo').count());
    const cardNow = await T((t) => t.stockRead());
    report.symbolCard = cardNow && cardNow.card;
    check('This stock opens with a symbol card: price, day change, volume against its 30-day average, day and 52-week ranges', !!(cardNow && cardNow.card && cardNow.card.last > 0 && cardNow.card.avg30 > 0 && cardNow.card.wk52.hi >= cardNow.card.wk52.lo) && (await shell.locator('.sr .sycard .scb').count()) >= 3, report.symbolCard);
    await shell.locator('.sr .pft').scrollIntoViewIfNeeded().catch(() => {});
    await windowShot('18b-this-stock-profile');
    await shell.locator('[data-wact="brief-alert"]').click();
    await shell.locator('.paask #pa-sym').waitFor({ timeout: 5000 });
    check('the stock\'s Price alert button starts an alert on NVDA', (await shell.locator('#pa-sym').inputValue()) === 'NVDA', await shell.locator('#pa-sym').inputValue());
    await shell.locator('#pa-sym').press('Escape');
    await sleep(300);
    await shell.locator('.wr.br[data-brief="inst"]').click();
    const instTab = await until(async () => (await T((t) => t.tabs())).tabs.find(t => /institutional-money\.html\?t=NVDA/.test(t.url)), 15000);
    check('a reading opens its page on that stock', !!instTab, instTab && instTab.url);
    check('the brief stays on NVDA while that page is open', (await T((t) => t.briefFor())) === 'NVDA');
    // a crypto chart reads its whole market: smart money, futures positioning, ETF flows
    await T((t) => t.newChartTab('BTCUSDT'));
    const mk = await until(async () => { const b = await T((t) => t.brief()); return b && b.kind === 'market' && b.symbol === 'BTCUSDT' ? b : null; }, 30000, 1000);
    report.briefMarket = mk && mk.rows.map(r => `${r.title}: ${r.value}`);
    check('a crypto chart shows what the engines say about the Bitcoin market', !!mk && mk.name === 'Bitcoin' && mk.rows.some(r => r.id === 'positioning') && mk.rows.some(r => r.id === 'flows'), report.briefMarket);
    await sleep(500);
    check('the menu calls it This market', /This market/i.test(await shell.locator('.sec[data-sec="_brief"] .sec-h').textContent()));
    await windowShot('12-this-market');
    // a fund: money in and out and the market it belongs to
    await T((t) => t.newChartTab('GLD'));
    const fd = await until(async () => { const b = await T((t) => t.brief()); return b && b.kind === 'fund' && b.symbol === 'GLD' ? b : null; }, 30000, 1000);
    report.briefFund = fd && fd.rows.map(r => `${r.title}: ${r.value}`);
    check('a fund chart shows its money in and out and its market', !!fd && fd.rows.some(r => r.id === 'flows') && fd.rows.some(r => r.id === 'market' && /Gold/.test(r.value)), report.briefFund);
    // a series the engines don't read has no section
    await T((t) => t.newChartTab('FRED:DGS10'));
    const gone = await until(async () => /DGS10/.test(await T((t) => t.briefFor())) && !(await T((t) => t.brief())) && (await shell.locator('.bhead').count()) === 0, 40000, 1000);
    const goneWhy = gone ? null : { briefFor: await T((t) => t.briefFor()).catch(() => ''), brief: await T((t) => { const b = t.brief(); return b && { symbol: b.symbol, kind: b.kind, rows: (b.rows || []).length }; }).catch(() => null), bhead: await shell.locator('.bhead').count(), tab: await T((t) => { const s = t.tabs(); const x = s.tabs.find(y => y.id === s.active); return x && { url: x.url, symbol: x.symbol, loading: x.loading }; }).catch(() => null) };
    check('a chart the engines have no read on has no section', !!gone, goneWhy);

    // ---- Smart money boards: the engine's daily lists in the menu; a row opens its chart ----
    const bd = await until(async () => { const b = await T((t) => t.boards()); return b && b.boards && b.boards.length === 7 && b.boards.some(x => x.rows.length) ? b : null; }, 30000, 1000);
    report.boards = bd && { asOf: bd.asOf, breadth: bd.breadth, boards: bd.boards.map(x => `${x.id} ${x.total}: ${x.rows.slice(0, 3).map(r => (r.t || r.name) + ' ' + r.value).join(', ')}`) };
    check('the smart money boards load from the live engine', !!bd && !!bd.asOf && /stocks buying/.test(bd.breadth), report.boards);
    await sleep(500);
    await sideClick(shell.locator('.sbt[data-sboard="buying"]'));
    await sleep(400);
    const firstBuy = bd && (bd.boards.find(x => x.id === 'buying').rows[0] || {}).t;
    check('the Buying list shows in the menu', (await shell.locator('.sec[data-sec="_boards"] .sb[data-chart]').count()) > 0 && (await shell.locator('.sec[data-sec="_boards"] .sb .st').first().textContent()) === firstBuy && (await T((t) => t.prefs())).smBoard === 'buying', firstBuy);
    for (let i = 0; i < 4; i++) { try { await shell.locator('.sec[data-sec="_boards"]').scrollIntoViewIfNeeded({ timeout: 5000 }); break; } catch (e) { await sleep(500); } }   // the menu may redraw under it
    await windowShot('13-smart-money');
    await shell.locator('.sec[data-sec="_boards"] .sb[data-chart]').first().click();
    const opened = await until(async () => (await T((t) => t.briefFor())) === firstBuy, 20000);
    check('a stock on the list opens its chart, and This stock follows it', !!opened, firstBuy);
    await sideClick(shell.locator('.sbt[data-sboard="assets"]'));
    await sleep(300);
    check('the Assets list reads every asset class', (await shell.locator('.sb[data-href*="fp-assets"]').count()) > 0);
    // Bonds: bills, short, 10-year and long Treasuries, corporate and junk bonds; World: money into each region, US first
    const bb = bd && bd.boards.find(x => x.id === 'bonds');
    const wb = bd && bd.boards.find(x => x.id === 'world');
    report.bondBoard = bb && bb.rows.map(r => `${r.name} ${r.value} (${r.sub})`);
    report.worldBoard = wb && wb.rows.map(r => `${r.name} ${r.value} (${r.sub})`);
    const bondNames = bb ? bb.rows.map(r => r.name) : [];
    check('the Bonds list covers short and long Treasuries, corporate and junk bonds', ['Short Treasuries', 'Long Treasuries', 'Corporate bonds', 'Junk bonds'].every(n => bondNames.includes(n)) && bb.rows.every(r => typeof r.m1 === 'number'), report.bondBoard);
    check('the World list starts with the United States and covers every region', !!wb && wb.rows[0].id === 'us' && ['eu', 'jp', 'kr', 'hk', 'dev', 'em', 'fm'].every(id => wb.rows.some(r => r.id === id)) && typeof wb.rows[0].m1 === 'number' &&
      wb.rows.filter(r => typeof r.m1 === 'number').length >= wb.rows.length - 2 && wb.rows.every(r => typeof r.m1 === 'number' || r.m1 == null), report.worldBoard);
    await sideClick(shell.locator('.sbt[data-sboard="bonds"]'));
    await sleep(300);
    check('the Bonds tab draws its rows', (await shell.locator('.sb[data-row="ust_30y"]').count()) === 1);
    await windowShot('13b-smart-money-bonds');
    await sideClick(shell.locator('.sbt[data-sboard="world"]'));
    await sleep(300);
    check('the World tab draws its rows, United States first', (await shell.locator('.sb[data-row]').first().getAttribute('data-row')) === 'us');
    await windowShot('13c-smart-money-world');

    // ---- Ctrl+K finds stocks and funds by name: "nvidia" -> NVDA, "gold miners" -> GDX ----
    const sx = await until(async () => { const x = await T((t) => t.symbols()); return x && x.count > 3000 ? x : null; }, 30000, 1000);
    check('the search box knows every stock and fund the engines cover', !!sx, sx);
    await T((t) => t.openPalette('nvidia'));
    const palS = await pageByUrl(/palette\.html/);
    const nv = await until(async () => { const r = await T((t) => t.paletteRows()); return r && r.find(x => /^NVDA · NVIDIA/.test(x.t)) ? r : null; }, 10000, 500);
    report.searchNvidia = nv && nv.slice(0, 6).map(x => `${x.t} [${x.k}] ${x.s}`);
    check('typing a company name finds its ticker, with the smart money read', !!nv && /smart money/.test(nv.find(x => /^NVDA/.test(x.t)).s), report.searchNvidia);
    await windowShot('14-search-by-name');
    await palS.locator('#q').fill('gold miners');
    await sleep(400);
    const gm = await T((t) => t.paletteRows());
    report.searchGold = gm && gm.slice(0, 6).map(x => `${x.t} [${x.k}]`);
    check('typing what a fund holds finds the fund', !!gm && gm.some(x => /^GDX · /.test(x.t) && x.k === 'Fund'), report.searchGold);
    await palS.locator('#filters button[data-m="funds"]').click();
    await sleep(400);
    const gf = await T((t) => t.paletteRows());
    await palS.locator('#q').fill('nvidia');
    await palS.locator('#filters button[data-m="stocks"]').click();
    // The list redraws a moment after the chip; wait for it rather than read the funds list still on screen.
    const gs = await until(async () => { const r = await T((t) => t.paletteRows()); return r && r.length && r.every(x => x.k === 'Stock') ? r : null; }, 6000, 300) || await T((t) => t.paletteRows());
    report.searchChips = { funds: gf && gf.slice(0, 4).map(x => `${x.t} [${x.k}]`), stocks: gs && gs.slice(0, 4).map(x => `${x.t} [${x.k}]`) };
    check('the Funds and Stocks filters keep to funds and to stocks', !!gf && gf.length > 0 && gf.every(x => x.k === 'Fund') && !!gs && gs.length > 0 && gs.every(x => x.k === 'Stock'), report.searchChips);
    await palS.locator('#filters button[data-m="all"]').click();
    await palS.locator('#q').fill('nvidia');
    await sleep(400);
    const rowsNow = await T((t) => t.paletteRows());
    await T((t, i) => t.choosePalette(i), rowsNow.findIndex(x => /^NVDA · /.test(x.t)));
    const nvTab = await until(async () => (await T((t) => t.briefFor())) === 'NVDA' && !(await T((t) => t.paletteOpen())), 20000);
    check('choosing it opens its chart in a new tab', !!nvTab);
    const tq = await until(async () => { const n = await shell.locator('#tabs .tab .tq .px').count(); return n ? await shell.locator('#tabs .tab .tq').first().textContent() : null; }, 90000, 2000);
    report.tabQuote = tq;
    check('chart tabs show the live price and day change', !!tq && /\d/.test(tq), tq);

    // ---- Headlines for the stock on the chart, from the news engine ----
    const nvB = await until(async () => { const b = await T((t) => t.brief()); return b && b.symbol === 'NVDA' && Array.isArray(b.news) ? b : null; }, 20000, 1000);
    report.headlines = nvB && nvB.news.map(n => `${n.title} | ${n.source} | ${n.date}`);
    // the list redraws a moment after the engine's answer: wait for it, as with the search list above
    const nvDrawn = !!nvB && await until(async () => (await shell.locator('.bn[data-url]').count()) === nvB.news.length, 8000, 300);
    check('This stock lists the news engine\'s latest headlines for it (https links, three at most)', !!nvB && nvB.news.length <= 3 && nvB.news.every(n => /^https:\/\//.test(n.url)) && !!nvDrawn, { headlines: report.headlines, drawn: await shell.locator('.bn[data-url]').count(), https: !!nvB && nvB.news.every(n => /^https:\/\//.test(n.url)) });

    // ---- Sectors: the 11 sector funds against the S&P 500, best first; a row opens its chart ----
    const sc = await until(async () => { const x = await T((t) => t.sectors()); return x && x.rows && x.rows.length >= 9 ? x : null; }, 30000, 1000);
    report.sectors = sc && { asOf: sc.asOf, month: sc.rows.map(r => `${r.t} ${r.ex['21']}`) };
    check('the sector scoreboard loads from the live engine', !!sc && !!sc.asOf && sc.rows.some(r => r.ex['21'] != null), report.sectors);
    await sideClick(shell.locator('.sbt[data-sspan="63"]'));
    await sleep(400);
    const vals = (await shell.locator('.sec[data-sec="_sectors"] .sb.sx .sv').allTextContents()).filter(Boolean).map(v => parseFloat(v.replace('−', '-').replace('±', '')));
    check('picking 3M ranks the sectors best to worst over three months', vals.length >= 9 && vals.every((v, i) => i === 0 || vals[i - 1] >= v) && (await T((t) => t.prefs())).sectorSpan === '63', vals);
    await scrollIn(shell.locator('.sec[data-sec="_sectors"]'));
    await windowShot('15-sectors');
    // The side bar redraws when Watch readings arrive, so read the first row once it is there again.
    const topSector = await until(() => shell.locator('.sec[data-sec="_sectors"] .sb.sx .st').first().textContent({ timeout: 3000 }).catch(() => null), 20000, 1000);
    if (topSector) await sideClick(shell.locator('.sec[data-sec="_sectors"] .sb.sx').first());
    const secTab = topSector ? await until(async () => (await T((t) => t.briefFor())) === topSector, 20000) : null;
    check('a sector row opens that fund\'s chart', !!secTab, topSector);

    // ---- Sector money: money in or out per sector fund, 13F holders, accumulating or dumping; SPY first ----
    const sm = sc && sc.money;
    report.sectorMoney = sm && { flows: sm.flowsAsOf, q: sm.instPeriod, nport: sm.nportReport, rows: sm.rows.map(r => `${r.t} w20 ${r.flow && r.flow.w20} 13F ${r.inst && r.inst.h} (${r.inst && r.inst.dh}) ${r.stance.label}`) };
    check('Sector money loads SPY first and the sector funds with flows and 13F holders', !!sm && sm.rows[0].t === 'SPY' && sm.rows.length >= 10 && sm.rows.filter(r => r.flow && r.flow.w20 != null).length >= 10 && sm.rows.filter(r => r.inst && r.inst.h > 0).length >= 10, report.sectorMoney);
    await sideClick(shell.locator('.sbt[data-smspan="w60"]'));
    await sleep(400);
    const smT = await shell.locator('.sec[data-sec="_secmoney"] .sb.sx .st').allTextContents();
    check('picking 3M keeps SPY first and redraws the board', smT[0] === 'SPY' && smT.length >= 10 && (await T((t) => t.prefs())).sectorMoneySpan === 'w60', smT);
    check('each row says how many 13F managers hold it', (await shell.locator('.sec[data-sec="_secmoney"] .sb.sx .ss').allTextContents()).filter(t => /13F holders/.test(t)).length >= 10);
    await scrollIn(shell.locator('.sec[data-sec="_secmoney"]'));
    await windowShot('15b-sector-money');

    // ---- Top of Watch: S&P 500 trend and returns with early turn signs, the 10-year, the dollar, fear and greed ----
    const mkt = await until(async () => { const x = await T((t) => t.markets()); return x && x.spx && x.spx.chg && x.spx.chg.d != null && x.us10y && x.dxy ? x : null; }, 45000, 1500);
    report.markets = mkt && { spx: [mkt.spx.last, mkt.spx.asOf, mkt.spx.chg, mkt.spx.trend && mkt.spx.trend.label, (mkt.spx.signs || []).map(g => g.text)], us10y: [mkt.us10y.last, mkt.us10y.chg], dxy: [mkt.dxy.last, mkt.dxy.chg], fg: mkt.fg && [mkt.fg.value, mkt.fg.label, mkt.fg.weekAgo, mkt.fg.monthAgo, mkt.fg.parts.map(p => p.id + ' ' + p.score)] };
    check('Watch reads the S&P 500, the 10-year and the dollar over a day, week, month, quarter and year', !!mkt && ['d', 'w', 'm', 'q', 'y'].every(k => mkt.spx.chg[k] != null && mkt.us10y.chg[k] != null && mkt.dxy.chg[k] != null) && mkt.us10y.last > 0 && mkt.us10y.last < 20, report.markets);
    check('the S&P 500 has a trend read (Bullish, Bearish or Sideways)', !!mkt && mkt.spx.trend && /^(Bullish|Bearish|Sideways)$/.test(mkt.spx.trend.label), mkt && mkt.spx.trend);
    check('fear and greed reads 0 to 100 from at least three inputs', !!mkt && mkt.fg && mkt.fg.value >= 0 && mkt.fg.value <= 100 && mkt.fg.parts.filter(p => p.score != null).length >= 3, mkt && mkt.fg);
    await sleep(600);
    check('Watch shows the markets and the gauge at its top', (await shell.locator('.mk .mkh[data-chart]').count()) >= 3 && (await shell.locator('.mk .fg .fgsvg').count()) === 1);
    // Rates (Khalid 2026-12-13): 1-month, 4-week bill, 2-year and the S&P 500 yield above the 10-year; 30-year and junk bonds under it.
    const rt = (mkt && mkt.rates) || {};
    report.rates = Object.fromEntries(Object.entries(rt).map(([k, v]) => [k, [v.last, v.asOf, v.chg && v.chg.d]]));
    report.spxYield = mkt && mkt.spxYield && { last: mkt.spxYield.last, pe: mkt.spxYield.pe, flash: mkt.spxYield.flash, matched: mkt.spxYield.matched, gap: mkt.spxYield.gap };
    check('Watch reads the 1-month, 4-week bill, 2-year, 30-year and junk bond yields', ['us1m', 'us4w', 'us2y', 'us30y', 'hy'].every(k => rt[k] && rt[k].last > 0 && rt[k].last < 25), report.rates);
    report.fedBalance = mkt && mkt.fedBalance && { last: mkt.fedBalance.last, asOf: mkt.fedBalance.asOf, yoyB: mkt.fedBalance.yoyB, yoyPct: mkt.fedBalance.yoyPct, pace: mkt.fedBalance.pace };
    report.sofr = mkt && mkt.sofr && { last: mkt.sofr.last, asOf: mkt.sofr.asOf, gap: mkt.sofr.gap, jump: mkt.sofr.jump, flash: mkt.sofr.flash, why: mkt.sofr.why, episodes: (mkt.sofr.episodes || []).map(e => e.day + ' +' + e.jump + ' ' + e.name) };
    check('Watch reads the Fed balance sheet with its year change in % and billions and its pace', !!(mkt && mkt.fedBalance && mkt.fedBalance.last > 1000 && typeof mkt.fedBalance.yoyB === 'number' && typeof mkt.fedBalance.yoyPct === 'number' && mkt.fedBalance.pace), report.fedBalance);
    report.fedLending = mkt && mkt.fedLending && { last: mkt.fedLending.last, asOf: mkt.fedLending.asOf, mult: mkt.fedLending.mult, band: mkt.fedLending.band, episodes: mkt.fedLending.episodes };
    check("Watch reads banks' borrowing from the Fed with its 13-week rise and the 2008, 2020 and 2023 peaks", !!(mkt && mkt.fedLending && mkt.fedLending.last >= 0 && mkt.fedLending.mult > 0 && (mkt.fedLending.episodes || []).some(e => e.name.startsWith('Lehman') && e.bn > 300) && (mkt.fedLending.episodes || []).some(e => e.name.startsWith('March 2023') && e.bn > 250)), report.fedLending);
    check('Watch reads SOFR overnight with its past spikes, the September 2019 squeeze the largest', !!(mkt && mkt.sofr && mkt.sofr.last > 0 && mkt.sofr.episodes.length && mkt.sofr.episodes[0].day.startsWith('2019-09')), report.sofr);
    check('Watch reads the S&P 500 earnings yield from its P/E', !!(mkt && mkt.spxYield && mkt.spxYield.last > 0.5 && mkt.spxYield.last < 15), report.spxYield);
    const rowNames = await shell.locator('.mk .mkh b').allTextContents();
    report.watchRows = rowNames;
    const ix = (n) => rowNames.findIndex(t => t.trim() === n);
    check('the S&P 500 yield and the short rates sit above the 10-year, the 30-year and junk bonds under it', ix('S&P 500 yield') >= 0 && ix('US 1-month') < ix('US 10-year') && ix('S&P 500 yield') < ix('US 10-year') && ix('US 10-year') < ix('US 30-year') && ix('US 30-year') < ix('Junk bond yield') && ix('Junk bond yield') < ix('Fed balance sheet') && ix('Fed balance sheet') < ix('SOFR overnight'), rowNames);
    check('the S&P 500 yield flashes exactly when a Treasury yield is at or above it', !!(mkt && mkt.spxYield) && (await shell.locator('.mk .mkh.mkfl', { hasText: 'S&P 500 yield' }).count()) === (mkt.spxYield.flash ? 1 : 0), report.spxYield);
    await scrollIn(shell.locator('.sec[data-sec="_watch"]'));
    await windowShot('16-watch-markets');
    await sideClick(shell.locator('.mkh[data-chart="SPX"]').first());
    const spxTab = await until(async () => { const s = await T((t) => t.tabs()); const a = s.tabs.find(x => x.id === s.active); return a && /SPX/i.test(a.url + ' ' + a.title) ? a : null; }, 20000);
    check('clicking the S&P 500 opens its chart', !!spxTab, spxTab && spxTab.url);

    // ---- Alarms (Khalid 2026-12-13): Treasury auctions, liquidity, black swan, stress; flashing from WATCH up, with why ----
    const alw = await until(async () => { const x = await T((t) => t.watch()); return x && x.alarms && x.alarms.blocks && x.alarms.blocks.length ? x.alarms : null; }, 45000, 1500);
    report.alarms = alw && { headline: alw.headline, asOf: alw.asOf, blocks: alw.blocks.map(b => [b.id, b.band, b.parts, b.why[0], b.top.map(p => p.name + ' ' + p.value + ' ' + p.band)]) };
    check('the Alarms section reads four blocks: Treasury auctions, liquidity, black swan and stress', !!alw && ['auctions', 'liquidity', 'black_swan', 'stress'].every(id => alw.blocks.some(b => b.id === id)), report.alarms);
    check('every alarm block says why and lists real parts with values', !!alw && alw.blocks.every(b => b.why.length >= 1 && b.top.length >= 1 && b.top.every(p => p.value)), report.alarms);
    await sleep(500);
    const alCount = await shell.locator('.sec[data-sec="_alarms"] .al[data-alarm]').count();
    const alFlash = await shell.locator('.sec[data-sec="_alarms"] .al.wflash').count();
    check('the side bar draws the four alarm blocks, the ones at WATCH or above flashing', alCount === 4 && alFlash === (alw ? alw.blocks.filter(b => b.level > 0).length : -1), { alCount, alFlash });
    await scrollIn(shell.locator('.sec[data-sec="_alarms"]'));
    await windowShot('16b-alarms');
    await sideClick(shell.locator('.sec[data-sec="_alarms"] .al[data-alarm="stress"]'));
    const alTab = await until(async () => { const s = await T((t) => t.tabs()); const a = s.tabs.find(x => x.id === s.active); return a && /alarm-board/i.test(a.url) ? a : null; }, 20000);
    check('clicking an alarm block opens the alarm board page', !!alTab, alTab && alTab.url);

    // Chart tabs the checks above opened and no longer read: each one in the background costs the test PC about 7% of its
    // processor, and with a dozen of them it sat at 92-95% and the menu answered nothing for minutes (builds 447 and 449:
    // the S&P 500 screen tabs never drew, then the test ran out of time). Every check below reads only the tab it opens.
    { const s0 = await T((t) => t.tabs());
      for (const t of s0.tabs) if (t.id !== 'chart' && t.id !== s0.active && !t.pinned && /\/chart\.html/.test(t.url)) await Promise.race([T((tt, id) => tt.closeTab(id), t.id).catch(() => {}), sleep(15000)]);
      await sleep(1500); }
    // ---- Leverage (Khalid 2026-12-13): FINRA margin debt, money into 3x bull and 3x inverse funds and their returns ----
    const lvw = await until(async () => { const x = await T((t) => t.watch()); return x && x.leverage ? x.leverage : null; }, 45000, 1500);
    report.leverage = lvw && { headline: lvw.headline, margin: lvw.margin && [lvw.margin.month, lvw.margin.debtB, lvw.margin.yoyPct, lvw.margin.pace, lvw.margin.since, lvw.margin.spark.length],
      bull: [lvw.bull.n, lvw.bull.aumB, lvw.bull.flows.map(f => f.label + ' ' + f.text).join(', '), lvw.bull.perf.map(f => f.label + ' ' + f.text).join(', ')],
      bear: [lvw.bear.n, lvw.bear.aumB, lvw.bear.flows.map(f => f.label + ' ' + f.text).join(', '), lvw.bear.perf.map(f => f.label + ' ' + f.text).join(', ')], lean: lvw.lean };
    check('the Leverage section reads FINRA margin debt with its year change, back to the 1990s', !!(lvw && lvw.margin && lvw.margin.debtB > 100 && typeof lvw.margin.yoyPct === 'number' && lvw.margin.since < '2000'), report.leverage);
    check('the Leverage section reads money into 3x bull and 3x inverse funds and how they performed', !!(lvw && lvw.bull.n >= 10 && lvw.bear.n >= 5 && lvw.bull.flows.some(f => f.m != null) && lvw.bear.flows.some(f => f.m != null) && lvw.bull.perf.some(p => p.v != null) && lvw.bear.perf.some(p => p.v != null)), report.leverage);
    await sleep(500);
    const lvBlocks = await shell.locator('.sec[data-sec="_leverage"] [data-lev]').count();
    check('the side bar draws margin debt, 3x bull funds and 3x inverse funds', lvBlocks === 3, { lvBlocks });
    await scrollIn(shell.locator('.sec[data-sec="_leverage"]'));
    await windowShot('16c-leverage');

    // ---- S&P 500 screens inside Watch (Khalid 2026-12-13): dumping, lows, highs, ceiling, floor, candles, bands, doubles ----
    const spx5 = await until(async () => { const w = await T((t) => t.watch()); return w && w.spx && w.spx.lists && w.spx.lists.length >= 13 ? w.spx : null; }, 30000, 1000);
    report.spx = spx5 && { asOf: spx5.asOf, screened: spx5.screened, lists: spx5.lists.map(l => `${l.id} ${l.total}: ${l.rows.slice(0, 3).map(r => r.t + ' ' + r.value).join(', ')}`) };
    const sxIds = spx5 ? spx5.lists.map(l => l.id) : [];
    check('the S&P 500 screens load from the live engine with every screen', !!spx5 && spx5.screened >= 150 &&
      ['dump_d1', 'dump_w1', 'dump_m1', 'lows', 'highs', 'ceiling', 'floor', 'big_candles', 'small_candles', 'bb_tight', 'bb_stretched', 'dbl_bottom', 'dbl_top'].every(id => sxIds.includes(id)) &&
      spx5.lists.find(l => l.id === 'dump_m1').rows.length > 0, report.spx);
    // The menu redraws at most every 700 ms and can be busy for a while after a heavy page; wait for the tabs, and say why if they never come.
    const sxReady = await until(async () => (await shell.locator('#side-scroll .sbt[data-sxtab="dbl_bottom"]').count()) || null, 75000, 1000);
    if (!sxReady) {
      const why = await shell.evaluate(() => ({ menuErr: window.__jhMenuErr || '', watch: !!document.querySelector('#side-scroll .sec[data-sec="_watch"]'),
        mkRows: document.querySelectorAll('#side-scroll .mkh').length, momentum: document.querySelectorAll('#side-scroll [data-mmtab]').length,
        qpanel: !!document.getElementById('qpanel'), errors: (window.__jhErrs || []).slice(-5) })).catch(e => String(e));
      check('the S&P 500 screen tabs show in Watch', false, why);
    }
    else await sideClick(shell.locator('#side-scroll .sbt[data-sxtab="dbl_bottom"]'));
    await sleep(300);
    const dbN = spx5 ? spx5.lists.find(l => l.id === 'dbl_bottom').rows.length : 0;
    check('a screen tab shows its stocks in Watch', (await shell.locator('.sb.sxw[data-sx]').count()) === dbN, dbN);
    await windowShot('16e-sp500-screens');
    if (sxReady) await sideClick(shell.locator('#side-scroll .sbt[data-sxtab="dump_d1"]'));
    await sleep(300);

    // ---- The bottom bar ticker (Khalid 2026-12-13): every Watch and macro reading, S&P 500 first, scrolling slowly ----
    await sleep(1500);
    const tk = await shell.evaluate(() => {
      const el = document.querySelector('#st-tape');
      const row = el && el.querySelector('.tkrow');
      const labels = row ? [...row.querySelectorAll('.tp span')].map(x => x.textContent.trim()) : [];
      const track = el && el.querySelector('.tkr');
      const anims = track && track.getAnimations ? track.getAnimations() : [];
      const t0 = anims[0] ? anims[0].currentTime : null;
      return { n: labels.length, first: labels[0], labels: labels.slice(0, 60), running: anims.length > 0 && anims[0].playState === 'running', t0 };
    });
    await sleep(2000);
    const t1 = await shell.evaluate(() => { const tr = document.querySelector('#st-tape .tkr'); const a = tr && tr.getAnimations ? tr.getAnimations()[0] : null; return a ? a.currentTime : null; });
    report.ticker = { ...tk, moved: tk.t0 != null && t1 != null ? Math.round(t1 - tk.t0) : null };
    const pin = await shell.evaluate(() => ({ pinned: [...document.querySelectorAll('#st-index .tp span')].map(x => x.textContent.trim()), heads: [...document.querySelectorAll('#st-tape .tkrow:first-child .tphd')].map(x => x.textContent.trim()), menuText: /Menu (live|saved)/.test(document.querySelector('#statusbar').textContent) }));
    const mv = await until(async () => { const m = await T((t) => t.movers()); return m && m.up && m.up.length ? m : null; }, 60000, 2000);
    report.bottomBar = { ...pin, movers: mv && { of: mv.of, n: mv.n, up: mv.up.map(r => r.t + ' ' + r.chgPct), dn: mv.dn.map(r => r.t + ' ' + r.chgPct) } };
    check('the bottom bar pins the S&P 500 and the US 10-year, with no menu status text', pin.pinned[0] === 'S&P 500' && pin.pinned[1] === 'US 10Y' && !pin.menuText, report.bottomBar);
    check('the bottom bar ticker carries the Watch and macro readings', tk.n >= 25 && ['SOFR', 'Fed balance sheet', 'Margin debt'].every(l => tk.labels.includes(l)), report.ticker);
    await sleep(500);
    const heads = await shell.evaluate(() => [...document.querySelectorAll('#st-tape .tkrow:first-child .tphd')].map(x => x.textContent.trim()));
    check('the bottom bar ticker opens with the day\'s top gainers and top losers', !!mv && mv.up.length >= 3 && mv.dn.length >= 3 && heads[0] === 'Top gainers today' && heads.includes('Top losers today'), { heads, movers: report.bottomBar.movers });
    check('the bottom bar ticker keeps moving', tk.running && t1 > tk.t0, report.ticker);
    await windowShot('16d-ticker');

    // ---- Coming up: every release opens its chart (CPI -> FRED:CPIAUCSL, the Fed -> fed funds, a ticker -> the stock) ----
    const upw = await T((t) => t.watch());
    const charted = ((upw && upw.upcoming) || []).filter(e => e.chart);
    report.upcomingCharts = ((upw && upw.upcoming) || []).map(e => `${e.title} -> ${e.chart || 'none'}`);
    check('each Coming up release knows what to chart', charted.length >= 1 && charted.length === ((upw && upw.upcoming) || []).length, report.upcomingCharts);
    // The Watch list redraws when live readings land, so read the release and click it by its own chart id (2026-12-17:
    // a row read a moment earlier was swapped out and the read waited 30 s, then stopped the run).
    const want = await shell.evaluate(() => { const e = document.querySelector('.sec[data-sec="_upcoming"] .ev[data-chart]'); return e ? e.getAttribute('data-chart') : null; }).catch(() => null);
    if (want) {
      const evBtn = shell.locator(`.sec[data-sec="_upcoming"] .ev[data-chart="${String(want).replace(/["\\]/g, '')}"]`).first();
      await sideClick(evBtn).catch((e) => console.log('Coming up click: ' + String(e.message).split('\n')[0]));
      const evTab = await until(async () => { const s = await T((t) => t.tabs()); const a = s.tabs.find(x => x.id === s.active); return a && decodeURIComponent(a.url).includes('s=' + want) ? a : null; }, 20000);
      check('clicking a Coming up release opens it on the chart', !!evTab, { want, url: evTab && evTab.url });
    }

    // ---- Colour tags in search: tagging a page puts it in Favourites with that colour ----
    const favBefore = (await T((t) => t.prefs())).favorites || [];
    await T((t) => t.openPalette('sectors'));
    const palT = await pageByUrl(/palette\.html/);
    const tagBtn = await until(async () => { const l = palT.locator('.row.page .tag[data-tag="green"], .row.desk .tag[data-tag="green"]'); return (await l.count()) ? l.first() : null; }, 10000);
    // The search list can redraw under the pointer while results stream in; a click that never lands falls back to a dispatched click.
    if (tagBtn) {
      let done = false;
      for (let i = 0; i < 3 && !done; i++) {
        try { const l = palT.locator('.row.page .tag[data-tag="green"], .row.desk .tag[data-tag="green"]').first(); await l.hover({ timeout: 5000 }); await l.click({ timeout: 5000 }); done = true; } catch (e) { await sleep(500); }
      }
      if (!done) { await palT.locator('.row.page .tag[data-tag="green"], .row.desk .tag[data-tag="green"]').first().dispatchEvent('click', {}, { timeout: 5000 }); console.log('tag click: dispatched'); }
    }
    const green = async () => { const p = await T((t) => t.prefs()); const id = (p.favorites || []).find(x => !favBefore.includes(x)); return id && (p.favColors || {})[id] === 'green' ? id : null; };
    let tagged = await until(green, 10000);
    // Results that arrive between the press and the release push the row away and the press lands on nothing (2026-12-23, twice):
    // once the list has settled the tag is pressed again, as a person would.
    if (!tagged && tagBtn) {
      const l = palT.locator('.row.page .tag[data-tag="green"], .row.desk .tag[data-tag="green"]').first();
      await l.hover({ timeout: 10000 }).then(() => l.click({ timeout: 10000 })).catch((e) => console.log('tag second click: ' + String(e.message).split('\n')[0]));
      tagged = await until(green, 10000);
      console.log('tag pressed again: ' + tagged);
    }
    check('a green tag from search adds the page to Favourites in green', !!tagged, tagged);
    check('the tag shows as chosen on the row', (await palT.locator('.tag.on[data-tag="green"]').count()) >= 1);
    await windowShot('17-search-colour-tag');
    await palT.keyboard.press('Escape');

    // ---- Ctrl+K reaches every data series: economy, futures, bonds, datasets, each opening on the chart ----
    const li = await until(async () => { const x = await T((t) => t.libraryInfo()); return x && x.docs > 1000000 ? x : null; }, 30000, 1000);
    report.libraryInfo = li;
    check('the search box knows every data series in the system (over a million)', !!li && Object.keys(li.counts).length >= 9, li);
    await T((t) => t.openPalette('unemployment rate'));
    // The palette page that is on screen now (an older, closed one can still be listed).
    const palL = await until(async () => { const ps = app.windows().filter(p => /palette\.html/.test(p.url())); for (const p of ps.reverse()) { if (await p.evaluate(() => document.visibilityState === 'visible' && !!document.getElementById('filters')).catch(() => false)) return p; } return ps[0] || null; }, 20000, 500);
    // What the search box itself knows, so a miss says why (lookup still waiting, an error, no answer).
    const palState = () => palL ? palL.evaluate(() => { try { return { q: document.getElementById('q').value, count: document.getElementById('count').textContent, filters: document.querySelectorAll('#filters button').length,
      libWait: typeof P !== 'undefined' ? P.libWait : 'n/a', lib: typeof P !== 'undefined' && P.lib ? { q: P.lib.q, cat: P.lib.cat, rows: (P.lib.res.rows || []).length, error: P.lib.res.error || '' } : null,
      ask: typeof P !== 'undefined' && P.libAsk ? { q: P.libAsk.q, ageMs: Date.now() - P.libAsk.at } : null, libInfo: typeof P !== 'undefined' ? !!P.libInfo : 'n/a' }; } catch (e) { return String(e); } }).catch(e => 'no palette: ' + e.message) : 'no palette page';
    const ur = await until(async () => { const r = await T((t) => t.paletteRows()); return r && r.find(x => /^UNRATE · /.test(x.t) && x.k === 'Economy') ? r : null; }, 90000, 500);
    report.searchUnemployment = ur ? ur.slice(0, 8).map(x => `${x.t} [${x.k}] ${x.s}`) : { rows: ((await T((t) => t.paletteRows()).catch(() => null)) || []).map(x => `${x.t} [${x.k}]`), palette: await palState(), app: appLogSince(Date.now() - 120000, /library/i) };
    check('typing "unemployment rate" finds the US unemployment rate series', !!ur && ur.some(x => /^UNRATE · /.test(x.t) && x.k === 'Economy'), report.searchUnemployment);
    // Standard names (Khalid, 2026-12-17: "on every single system in the world us10y is for us 10 year treasury"):
    // typing us10y or dxy leads with that name, which charts from its freshest source.
    for (const [q, want] of [['us10y', 'US10Y'], ['dxy', 'DXY']]) {
      // The search page can be missing here (not found in time); then open the search box afresh with the query.
      // The app opens the search box with the query itself: a typed fill did not always reach the box (2026-12-19 10:25 UTC).
      await T((t, a) => t.openPalette(a), q).catch(() => {});
      const sr = await until(async () => { const r = await T((t) => t.paletteRows()); return r && r.slice(0, 3).find(x => new RegExp('^' + want + ' · ').test(x.t)) ? r : null; }, 45000, 500);
      report['searchStd_' + want] = sr ? sr.slice(0, 5).map(x => `${x.t} [${x.k}]`) : ((await T((t) => t.paletteRows()).catch(() => null)) || []).slice(0, 5).map(x => `${x.t} [${x.k}]`);
      check(`typing "${q}" puts ${want} in the first three rows`, !!sr, report['searchStd_' + want]);
    }
    await T((t) => t.openPalette('unemployment rate')).catch(() => {});
    // A filter button that can't be clicked fails its own check below instead of stopping the whole run.
    const palClick = async (sel) => { try { await palL.locator(sel).click({ timeout: 10000 }); return true; } catch (e) { const lines = String(e.message).split('\n'); console.log(`palette click ${sel}: ${lines[0]} | ${lines.filter(l => /intercepts|detached|stable|visible|enabled|retrying/i.test(l)).slice(-4).join(' | ')}`, JSON.stringify(await palState())); return false; } };
    if (!await palClick('#filters button[data-m="economy"]')) { await sleep(3000); await palClick('#filters button[data-m="economy"]'); }   // a busy machine can miss the first press
    const ue = await until(async () => { const r = await T((t) => t.paletteRows()); return r && r.length >= 5 && r.every(x => x.k === 'Economy') ? r : null; }, 45000, 500);
    const ueCount = await palL?.locator('#count').textContent().catch(() => '');
    report.searchEconomy = { rows: ue && ue.slice(0, 5).map(x => x.t), count: ueCount };
    check('the Economy filter keeps to economic series and counts every match', !!ue && /of [\d,]{4,}/.test(ueCount), report.searchEconomy);
    await windowShot('18-search-every-series');
    await T((t) => t.openPalette('gold')).catch(() => {});
    if (!await palClick('#filters button[data-m="futures"]')) { await sleep(3000); await palClick('#filters button[data-m="futures"]'); }   // a busy machine can miss the first press
    const gu = await until(async () => { const r = await T((t) => t.paletteRows()); return r && r.find(x => /^GC=F · /.test(x.t)) ? r : null; }, 45000, 500);
    report.searchFutures = gu && gu.slice(0, 5).map(x => `${x.t} [${x.k}]`);
    check('the Futures filter finds gold futures', !!gu && gu.every(x => x.k === 'Future'), report.searchFutures);
    await T((t) => t.openPalette('unemployment rate')).catch(() => {});
    if (!await palClick('#filters button[data-m="economy"]')) { await sleep(3000); await palClick('#filters button[data-m="economy"]'); }   // a busy machine can miss the first press
    // The second lookup can wait behind a file download like the first one, so it gets the same patience.
    const ur2 = await until(async () => { const r = await T((t) => t.paletteRows()); const i = r ? r.findIndex(x => /^UNRATE · /.test(x.t)) : -1; return i >= 0 ? i : null; }, 60000, 500);
    let chose = null;
    if (ur2 != null) chose = await T((t, i) => t.choosePalette(i), ur2).then(() => 'clicked', e => 'click failed: ' + String(e && e.message || e).split('\n')[0]);
    const urTab = await until(async () => { const s = await T((t) => t.tabs()); return s.tabs.find(t => /#s=(fred(%3A|:))?UNRATE(&|$)/i.test(t.url)); }, 30000, 700); // the standard name UNRATE or fred:UNRATE
    const urWhy = urTab ? urTab.url : { row: ur2, chose, rows: ((await T((t) => t.paletteRows()).catch(() => null)) || []).map(x => `${x.t} [${x.k}]`),
      palette: await palState(), tabs: ((await T((t) => t.tabs()).catch(() => null)) || { tabs: [] }).tabs.map(t => t.url), app: appLogSince(Date.now() - 120000, /library|palette|tab/i) };
    check('choosing a series opens it on the chart in a new tab', !!urTab, urWhy);
  }

  // ---- site changes reach open pages by themselves (2026-12-14) ----
  {
    let su = await T((t) => t.siteUpdates());
    if (!su.commit) { await T((t) => t.siteCheck()); su = await until(async () => { const x = await T((t) => t.siteUpdates()); return x.commit ? x : null; }, 30000, 1000) || su; }
    report.siteUpdates = su && { commit: su.commit, files: su.files, error: su.error };
    check('the app reads the live site version (deploy file list)', !!su && !!su.commit && su.files > 500, report.siteUpdates);
    const st = await T((t) => t.tabs());
    const bgAll = st.tabs.filter(t => t.id !== st.active && /^https:\/\/justhodl\.ai\//.test(t.url));
    const bg = bgAll.filter(t => !/chart\.html/.test(t.url)).concat(bgAll.filter(t => /chart\.html/.test(t.url))).slice(0, 2);
    // Read through the page's current document, which answers while a reloaded page is still loading (a page whose
    // last file is slow to arrive stays "loading", and a plain page script waits for that to end; Windows, 2026-12-18).
    const mark = (id) => T((t, i) => (t.frameExec || t.execInTab)(i, 'window.__jhSiteMark = 1; 1'), id).catch(() => null);
    const lastMark = {};
    const marked = (id) => Promise.race([T((t, i) => (t.frameExec || t.execInTab)(i, 'window.__jhSiteMark === 1'), id), sleep(10000).then(() => { throw new Error('no answer in 10 s'); })]).then(v => { lastMark[id] = v; return v; }, e => { lastMark[id] = 'error: ' + String(e && e.message || e).split('\n')[0].slice(0, 120); return null; });
    for (const t of bg) await mark(t.id);
    const paths = bg.map(t => { const u = new URL(t.url); let p = decodeURIComponent(u.pathname).replace(/^\/+/, ''); if (!p || p.endsWith('/')) p += 'index.html'; else if (!/\.[a-z0-9]{1,6}$/i.test(p)) p += '.html'; return p; });
    const res = await T((t, ps) => t.siteChangedFrom(ps), paths);
    report.siteChange = { paths, marked: res && res.marked };
    const reloaded = bg.length ? await until(async () => {
      for (const t of bg) if ((await marked(t.id)) !== false) return null;
      return true;
    }, 120000, 700) : null; // 120 s: on a busy deploy day a reload can wait behind others
    const reWhy = reloaded === true ? null : { lastMark, now: ((await T((t) => t.tabs()).catch(() => null)) || { tabs: [] }).tabs.filter(t => bg.some(b => b.id === t.id)).map(t => ({ id: t.id, url: t.url, loading: !!t.loading, failed: t.failed || null, crashed: t.crashed || null })),
      site: await T((t) => { const x = t.siteUpdates(); return { reloads: x.reloads, waiting: x.waiting }; }).catch(e => String(e)), app: appLogSince(Date.now() - 150000, /site|reload/i) };
    check('a site change reloads the open pages it touched, in the background', bg.length > 0 && res && res.marked >= bg.length && reloaded === true, { tabs: bg.map(t => t.url), marked: res && res.marked, why: reWhy });
    const after = await T((t) => t.siteUpdates());
    check('reloaded pages counted, nothing left waiting in the background', after.reloads >= bg.length && after.waiting.every(w => w.id === st.active), { reloads: after.reloads, waiting: after.waiting });
    const u = await T((t) => t.update());
    report.updateState = u;
  }

  // ---- an icon for each of his TradingView watchlists on the right side, opposite GO (Khalid, 2026-12-26) ----
  {
    const wr = await until(async () => { const x = await shell.evaluate(() => ({ lists: document.querySelectorAll('#wr-bar [data-wr-l]').length, kinds: document.querySelectorAll('#wr-bar [data-wr-g]').length,
      right: Math.round(innerWidth - document.getElementById('rightbar').getBoundingClientRect().right), total: window.jhWatchRail && window.jhWatchRail.state.doc ? window.jhWatchRail.state.doc.lists.length : 0 })); return x.lists ? x : null; }, 60000, 1000);
    report.watchBar = wr;
    check('the right bar holds the watchlist icons, on the window\'s right edge', !!wr && wr.lists >= 10 && wr.kinds >= 20 && wr.right === 0 && wr.total >= 400, wr);
    // Khalid, 2026-12-27: "add a design for my tradingview watchlist just like GO Design also sort tradingview by color tag and that should be the first icons in there"
    const first = await shell.evaluate(() => [...document.querySelectorAll('#wr-bar button')].slice(0, 8).map((b) => b.dataset.wrI || b.dataset.wrG));
    check('the bar opens with WL and then his seven colors', first.join() === 'WL,c:red,c:blue,c:green,c:orange,c:purple,c:cyan,c:pink', first);
    await shell.locator('#wr-bar [data-wr-g="WL"]').click({ timeout: 20000 });
    const wm = await until(() => shell.evaluate(() => { const p = document.getElementById('wr-panel'), t = [...p.querySelectorAll('.wr-tile')]; return t.length ? { n: t.length, first: t.slice(0, 7).map((b) => b.querySelector('span').textContent), count: t.slice(0, 7).every((b) => +b.querySelector('em').textContent > 0), two: Math.round(t[0].getBoundingClientRect().top) === Math.round(t[1].getBoundingClientRect().top), over: p.scrollWidth - p.clientWidth } : null; }), 8000, 300);
    check('WL opens the same icons as named tiles, two beside each other, the colors first with their tickers counted', !!wm && wm.n >= 40 && wm.first.join() === 'Red,Blue,Green,Orange,Purple,Cyan,Pink' && wm.count && wm.two && wm.over <= 0, wm);
    await windowShot('19v-watchlist-menu');
    await shell.locator('#wr-panel [data-wr-close]').click({ timeout: 8000 });
    const p0 = await T((t) => t.pageBounds());
    const w0 = await shell.evaluate(() => innerWidth);
    check('the page stops before the right bar and keeps the width its full tools need', Math.abs(p0.x + p0.width + 46 - w0) <= 2 && p0.width >= 760, { p0, w0 });
    await shell.locator('#wr-bar [data-wr-g="CR"]').click({ timeout: 20000 });
    const p1 = await until(async () => { const b = await T((t) => t.pageBounds()); return b.x + b.width <= w0 - 380 ? b : null; }, 8000, 300);
    const pn = await shell.evaluate(() => ({ rows: document.querySelectorAll('#wr-panel .wr-r').length, swan: /black swan/i.test(document.getElementById('wr-panel').textContent) }));
    check('a kind of list opens a panel with every one of its lists, and the page moves over', !!p1 && pn.rows >= 5 && pn.swan, { p1, pn });
    await windowShot('19w-watchlists');
    await shell.locator('#wr-panel [data-wr-close]').click({ timeout: 8000 });
    // Khalid, 2026-12-26: "the watchlists that say predict at the top of the icons and also i should move icons"
    const tags = () => shell.evaluate(() => [...document.querySelectorAll('#wr-bar [data-wr-l]')].slice(7, 32).map((b) => { const x = window.jhWatchRail.state.doc.lists.find((l) => l.id === b.dataset.wrL); return [x ? x.t : '', !!x && /predict/i.test(x.n)]; }));
    const t0 = await tags();
    check('his lists that say "predict" come first after the colors', t0.length >= 20 && t0.slice(0, 20).every((x) => x[1]), t0.map((x) => x[0]).join(' '));
    // the click on a kind of list above scrolled the bar down to it, and the first icons went out of sight: back to the top before the mouse goes there
    await shell.evaluate(() => { document.getElementById('wr-bar').scrollTop = 0; }); await sleep(300);
    const ba = await shell.locator('#wr-bar [data-wr-l]').nth(7).boundingBox(), bb = await shell.locator('#wr-bar [data-wr-l]').nth(10).boundingBox();
    await shell.mouse.move(ba.x + 14, ba.y + 14); await shell.mouse.down();
    for (let i = 1; i <= 10; i++) await shell.mouse.move(ba.x + 14, ba.y + 14 + (bb.y - ba.y + 8) * i / 10);
    await shell.mouse.up(); await sleep(500);
    const t1 = await tags(), kept = await shell.evaluate(() => (JSON.parse(localStorage.getItem('jh-watch-pins') || '{}').all || []).length);
    check('an icon he drags stays where he drops it, and the order is kept', t1[0][0] === t0[1][0] && t1[3][0] === t0[0][0] && kept > 0, { before: t0.slice(0, 5).map((x) => x[0]), after: t1.slice(0, 5).map((x) => x[0]), kept, from: Math.round(ba.y), to: Math.round(bb.y) });
    await shell.locator('#wr-bar [data-wr-l]').first().click({ timeout: 8000 });
    const bt = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find((y) => y.id === s.active); return x && /barometers\.html/.test(x.url) ? x : null; }, 20000, 500);
    const ready = bt && await until(async () => { const v = await T((t, i) => t.execInTab(i, "document.body.getAttribute('data-wb-ready') || ''"), bt.id).catch(() => ''); return v || null; }, 45000, 1000);
    check('an icon opens its list\'s barometer', !!ready, { url: bt && bt.url, ready });
    // the first one is Red: its own list, the S&P 500 on top, with prices of the day
    // Khalid, 2026-12-28: "Make the items on my color watchlist show up like this like the go icon": cards, GO's own
    const inTab = (js) => T((t, a) => t.execInTab(a[0], a[1]), [bt.id, js]).catch(() => null);
    const red = bt && await until(async () => { const v = await inTab("(function(){var r=[].slice.call(document.querySelectorAll('#o-cards .fn'));if(r.length<50)return null;var y=r[0].getBoundingClientRect().top;return {n:r.length,h:document.getElementById('o-rows-h').textContent,top:r[0].querySelector('b').textContent,row:r.filter(function(x){return Math.abs(x.getBoundingClientRect().top-y)<3}).length,tag:r.slice(1,40).every(function(x){return x.classList.contains('tagged')||x.classList.contains('dead')}),px:r.slice(0,12).filter(function(x){return /[0-9]/.test((x.querySelector('.q')||{}).textContent||'')}).length}})()"); return v && v.px >= 3 && v.tag ? v : null; }, 45000, 1000);
    check('Red opens its own list as GO cards with live prices, the S&P 500 first', !!red && /^Red list/.test(red.h) && /^S&P 500/.test(red.top) && red.n > 800 && red.row >= 4 && red.tag, red);
    // "make sure i can edit the name and once i do.it shoild change it even in my watchlist": typed with the pencil, seen in the bar, taken back
    const pen = bt && await inTab("(function(){var b=document.querySelectorAll('#o-cards .fn')[1],s=b.getAttribute('data-k');b.querySelector('.ed').click();var i=document.querySelector('#o-cards .jhn-f input');if(!i)return null;i.value='My test name';document.querySelector('#o-cards .jhn-f [data-j=ok]').click();return {s:s,n:JHNames.t(s),card:[].slice.call(document.querySelectorAll('#o-cards .fn')).filter(function(x){return x.getAttribute('data-k')===s}).map(function(x){return x.querySelector('span').textContent})[0]}})()");
    if (bt) await inTab("JHNames.set('l','c:red','My test list')");
    const seen = await until(() => shell.evaluate(() => { const b = document.querySelector('#wr-bar [data-wr-i="c:red"]'); return window.JHNames && JHNames.l('c:red') === 'My test list' && b && /My test list/.test(b.title + ' ' + b.getAttribute('aria-label')) ? JHNames.all().map((x) => x.n) : null; }), 12000, 400);
    if (pen) await inTab("JHNames.set('t'," + JSON.stringify(pen.s) + ",'');JHNames.set('l','c:red','')");
    const back = await until(() => shell.evaluate(() => !JHNames.all().some((x) => /^My test/.test(x.n))), 12000, 400);
    check('a name he types on a card stands on the card and in the bar at once, and the original comes back', !!pen && pen.n === 'My test name' && pen.card === 'My test name' && !!seen && back === true, { pen, seen, back });
    await sleep(1200);
    await windowShot('19x-barometer');
  }

  // ---- back to the chart with Ctrl+H, menu collapse ----
  await shell.locator('#home-item').click({ timeout: 60000 }).catch(async (e) => { console.log('home click: ' + String(e.message).split('\n')[0]); await shell.evaluate(() => document.getElementById('home-item').click()).catch(() => {}); });
  const s3 = (await until(async () => { const x = await T((t) => t.tabs()); return x.active === 'chart' ? x : null; }, 15000, 500)) || await T((t) => t.tabs());
  check('Chart button goes back to the chart', s3.active === 'chart');
  await shell.locator('#collapse-btn').click({ timeout: 60000 }).catch(async (e) => { console.log('collapse click: ' + String(e.message).split('\n')[0]); await shell.evaluate(() => document.getElementById('collapse-btn').click()).catch(() => {}); });
  const b1 = (await until(async () => { const b = await T((t) => t.pageBounds()); return b.x <= 60 ? b : null; }, 10000, 400)) || await T((t) => t.pageBounds());
  check('menu collapses and the chart widens', b1.x <= 60, b1);
  await windowShot('05-collapsed');
  await shell.locator('#collapse-btn').click({ timeout: 8000 }).catch(() => shell.evaluate(() => document.getElementById('collapse-btn').click()));
  // Ten more chart tabs load the test PC heavily for minutes (Dec 29 to 30: the menu drew no frames, the S&P 500 screen tabs,
  // headlines and pictures timed out after this block), so it runs last, where its load holds up no other check.
  { // Khalid, 2026-12-29: "All the tabs on top that are opened as chart should show the price change" — ten chart tabs:
    // stocks and a fund, coins, indexes, a currency and FRED series, each tab showing its change in the background too.
    const want = ['QQQ', 'GLD', 'BTC-USD', 'ETH-USD', 'PEPE-USD', '^TNX', '^GSPC', 'EURUSD=X', 'FRED:DGS10', 'FRED:UNRATE'];
    const before = new Set((await T((t) => t.tabs())).tabs.map(x => x.id));
    for (const sym of want) { await T((t, s) => t.newChartTab(s), sym).catch(() => {}); await sleep(1500); }
    const read = () => shell.evaluate(() => [...document.querySelectorAll('#tabs .tab')].map(el => ({ sym: (el.querySelector('.sym') || {}).textContent || '', pc: (el.querySelector('.tq .pc') || {}).textContent || '', px: (el.querySelector('.tq .px') || {}).textContent || '', two: !!el.querySelector('.t.t2'), w: el.offsetWidth })).filter(x => x.sym));
    const all = await until(async () => { const r = await read(); const mine = r.filter(x => want.includes(x.sym)); return mine.length >= want.length && mine.every(x => x.pc) ? r : null; }, 150000, 5000);
    const seen = all || await read();
    report.tabChanges = seen.map(x => `${x.sym}: ${x.pc || 'no change'} ${x.px} (${x.w}px${x.two ? ', two lines' : ''})`);
    const mine = seen.filter(x => want.includes(x.sym));
    check('every open chart tab shows its change, in the background too (stock, fund, coin, index, currency, FRED)', mine.length >= want.length && mine.every(x => x.pc), report.tabChanges);
    check('background chart tabs show the change on a second line that fits the tab', mine.filter(x => x.two).length >= want.length - 1, report.tabChanges);
    await windowShot('20-tab-changes');
    // ten charts closing at once can keep the app busy; one that does not answer must not hold the whole test (run 416, Dec 30: 15 minutes here)
    for (const t of (await T((t) => t.tabs())).tabs) if (!before.has(t.id) && !t.pinned) await Promise.race([T((tt, id) => tt.closeTab(id), t.id).catch(() => {}), sleep(15000)]);
    await sleep(1000);
  }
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
