'use strict';
// JustHodl desktop app — main process.
// Layout: [sidebar | tabs (WebContentsView per page)] under a top bar, status bar at the bottom.
// The chart (chart.html) is the first tab and the home of the app; chart desks open inside it.
const { app, BrowserWindow, WebContentsView, ipcMain, session, Menu, shell, Notification, nativeTheme, net, dialog, desktopCapturer, clipboard, ClipboardItem, powerMonitor, powerSaveBlocker, safeStorage } = require('electron');
const path = require('path');
const fs = require('fs');

const zlib = require('zlib');
const { SITE, SESSION_KEY, LAYOUT, dataUrls, S3_ROOT, PROXY, SITE_MANIFEST_URL, SITE_CHECK_MS, SITE_IDLE_S } = require('./config');
const { Door, deviceKey, COOKIE: DOOR_COOKIE } = require('./door');
const { Link, putSession } = require('./link');
const { classify, toSiteUrl, parseDeepLink, cleanUserAgent, cleanSymbol, cleanSeriesId, seriesUrl } = require('./links');
const { Store } = require('./store');
const Names = require('../shared/names');
const WatchRail = require('../shared/watchrail');   // Khalid 2026-12-27: the order of his watchlist icons, checked the same way as the site does
const ToolCats = require('../shared/toolcats');   // Khalid 2026-12-19: icon order record (shared with the site's jh-tool-cats.js)
const { Catalog } = require('./catalog');
const { Tabs } = require('./tabs');
const { startUpdater } = require('./updater');
const { SiteUpdates } = require('./siteupdates');
const { Watcher } = require('./watch');
const WS = require('./workspaces');
const { PriceAlerts, CHART_KEY } = require('./alerts');
const colorTags = require('./colortags');
const { TabQuotes } = require('./tabquotes');
const { DayMovers } = require('./daymovers');
const { SymbolBrief } = require('./brief');
const { SmartBoards } = require('./boards');
const { SectorBoard } = require('./sectors');
const { MarketPulse } = require('./markets');
const { StockRead } = require('./stockread');
const { SymbolIndex } = require('./symbols');
const { SeriesLibrary, datasetHref } = require('./library');
const { Coding } = require('./coding');   // Khalid 2026-12-27: his coding AI practises on his own computers
const { OwnerLine } = require('./ownerline');
const { Desk, loadCatalog } = require('./assistant/desk');
const { Notes } = require('./assistant/notes');
const { YouTube } = require('./youtube');
const { Videos, VideoQueue, ID: VIDEO_ID } = require('./videos');   // Khalid 2026-12-27: a YouTube link on the Brain page, written out

if (process.env.JH_USER_DATA) app.setPath('userData', process.env.JH_USER_DATA);
// Test runs only: the build PC's Windows can count the app window as covered (by a toast or the window picker used for
// test pictures), and Chromium then stops drawing frames, so clicks in the menu wait for a minute. Keep drawing.
if (process.env.JH_E2E === '1') {
  app.commandLine.appendSwitch('disable-features', 'CalculateNativeWinOcclusion');
  app.commandLine.appendSwitch('disable-backgrounding-occluded-windows');
  // No 'disable-renderer-backgrounding' (Dec 16 to Dec 31): it kept every hidden chart tab running at full speed, so the test
  // PC sat at 92% CPU with a dozen tabs open and the menu drew no frame for a minute (build 447). Hidden tabs slow down in
  // the test as they do on his computer; the two switches above keep the visible window drawing.
}
if (process.platform === 'win32') app.setAppUserModelId('ai.justhodl.desktop');   // Windows toasts carry the app's name

const ROOT = path.join(__dirname, '..');
const RENDERER = path.join(ROOT, 'renderer');
const PRELOAD_SHELL = path.join(ROOT, 'preload', 'shell.js');
const PRELOAD_PAGE = path.join(ROOT, 'preload', 'page.js');
const PRELOAD_LINK = path.join(ROOT, 'preload', 'link.js');
const BUNDLED_INDEX = app.isPackaged ? path.join(process.resourcesPath, 'app-index.json') : path.join(ROOT, '..', 'build', 'app-index.json');
// The site's series search (jh-search-lib.js), copied into the app at build time; in a dev run, the repo's own copy.
const LIBRARY_FILES = app.isPackaged ? [path.join(process.resourcesPath, 'jh-search-lib.js')]
  : [path.join(ROOT, '..', 'build', 'jh-search-lib.js'), path.join(ROOT, '..', '..', 'jh-search-lib.js')];
const LOG_FILE = () => path.join(app.getPath('userData'), 'app.log');

function log(...a) {
  const line = `[${new Date().toISOString()}] ${a.join(' ')}\n`;
  if (!app.isPackaged || process.env.JH_E2E) process.stdout.write(line);
  try { fs.appendFileSync(LOG_FILE(), line); } catch (e) { /* ignore */ }
}

// ---------- single instance + justhodl:// links ----------
if (!app.requestSingleInstanceLock()) { app.quit(); }
if (process.defaultApp) {
  if (process.argv.length >= 2) app.setAsDefaultProtocolClient('justhodl', process.execPath, [path.resolve(process.argv[1])]);
} else {
  app.setAsDefaultProtocolClient('justhodl');
}

let win = null;
let tabs = null;
let store = null;
let catalog = null;
let updater = null;
let siteUpdates = null;
let palette = null;
let paletteOpen = false;
let updateStatus = { state: 'off' };
let pendingLink = null;
let watcher = null;
let priceAlerts = null;
let tabQuotes = null;
let dayMovers = null;
// Each chart tab carries its symbol's last price and day change (q), like TradingView's tabs.
function withQuotes(s) {
  if (!tabQuotes || !s || !s.tabs) return s;
  return { ...s, tabs: s.tabs.map(t => { const q = t.symbol ? tabQuotes.get(cleanSymbol(t.symbol)) : null; return q ? { ...t, q: { px: q.px, chgPct: q.chgPct, chgPts: q.chgPts == null ? null : q.chgPts, basis: q.basis || 'day', asOf: q.asOf || '' } } : t; }) };
}
function tabSymbols() {
  if (!tabs) return [];
  return [tabs.chart, ...tabs.tabs].filter(t => t && t.chart && t.chart.symbol).map(t => cleanSymbol(t.chart.symbol)).filter(Boolean);
}
let symbolBrief = null;
let stockRead = null;
let smartBoards = null;
let sectorBoard = null;
let marketPulse = null;
let symbolIndex = null;
let seriesLibrary = null;
let briefFor = '';
const shownToasts = [];   // e2e only: what the app showed as Windows toasts

function send(channel, payload) {
  if (win && !win.isDestroyed()) win.webContents.send(channel, payload);
  if (palette && !palette.webContents.isDestroyed()) palette.webContents.send(channel, payload);
}

// Khalid 2026-12-16: the coloured buttons under Chart open one section in a panel beside the left bar; the page moves over by its width.
let quickPanelW = 0;
// In a small window the menu gives the right bar its room, so the page keeps the 760 points its full tools need (shell.css --side is the same sum).
function menuWidth(w) { return Math.min(LAYOUT.sidebar, Math.max(180, w - LAYOUT.rightbar - 760)); }
function sidebarWidth(w) { return (store.get('sidebarCollapsed') ? LAYOUT.sidebarCollapsed : menuWidth(w)) + quickPanelW; }

// Khalid 2026-12-26: "create an icon for each one [of my TradingView watchlists] on the right hand side the opposite from where
// go.icon is": a bar of icons on the right, on every page; its panel moves the page over by its width.
let watchPanelW = 0;
function rightWidth() { return LAYOUT.rightbar + watchPanelW; }

// Khalid 2026-12-16: "the Go engine should always open full screen and have the mark to close it". While GO is open the page
// that asked gets the whole window (side bar, top bar and status bar covered) until its X, Esc or a new page ends it.
let fullViewWc = null;
function pageBounds() {
  const [w, h] = win.getContentSize();
  const a = tabs && tabs.active;
  if (fullViewWc && !fullViewWc.isDestroyed() && a && a.view.webContents === fullViewWc) return { x: 0, y: 0, width: w, height: h };
  const x = sidebarWidth(w);
  return { x, y: LAYOUT.topbar, width: Math.max(100, w - x - rightWidth()), height: Math.max(100, h - LAYOUT.topbar - LAYOUT.statusbar) };
}

// Khalid 2027-01-01 ("My system is very slow and isnt loading"): the page he opens comes first. pageOpening: the tab he is on is still loading
// (and for 3 seconds after); usingApp: JustHodl is the window in front and he touched mouse or keys in the last minute. Background work (video lists,
// the sound check, the coding practice) steps back while either holds and carries on by itself afterwards.
let openedAt = 0;
function pageOpening() {
  const a = tabs && tabs.active;
  if (a && a.loading) { openedAt = Date.now(); return true; }
  return Date.now() - openedAt < 3000;
}
function usingApp() {
  try { return !!(win && !win.isDestroyed() && win.isFocused() && !win.isMinimized() && powerMonitor.getSystemIdleTime() < 60); } catch (e) { return false; }
}

function layout() {
  if (!win || win.isDestroyed()) return;
  tabs.layout();
  if (palette && paletteOpen) {
    const [w, h] = win.getContentSize();
    palette.setBounds({ x: 0, y: 0, width: w, height: h });
  }
}

// ---------- opening things ----------
function findDesk(key) {
  const ix = catalog.index;
  return ix && ix.desks.find(d => d.key === key);
}

function engineUrl(name) {
  const ix = catalog.index;
  const e = ix && ix.engines.find(x => x.name === name);
  if (e && e.page) return e.page;
  if (e && e.docs && e.docs.length) return '/engine.html?e=' + encodeURIComponent(e.docs[0].replace(/^data\//, '').replace(/\.json$/, ''));
  return '/engines.html';
}

async function openItem(item, opts = {}) {
  if (!item) return;
  const newTab = !!opts.newTab;
  if (item.type === 'desk') {
    const desk = findDesk(item.key);
    if (!desk) return;
    store.pushRecent('desk:' + desk.key);
    if (newTab || store.get('deskOpens') === 'tab') tabs.open(desk.href, { newTab: false });
    else await tabs.openDeskInChart(desk);
  } else if (item.type === 'page') {
    store.pushRecent('page:' + item.href);
    tabs.open(item.href, { newTab });
  } else if (item.type === 'engine') {
    store.pushRecent('engine:' + item.name);
    tabs.open(engineUrl(item.name), { newTab });
  } else if (item.type === 'url') {
    const kind = classify(toSiteUrl(item.url));
    if (kind === 'app') tabs.open(item.url, { newTab });
    else if (kind === 'x') tabs.openX(item.url);
    else if (kind === 'external') shell.openExternal(item.url).catch(() => {});
  } else if (item.type === 'home') {
    tabs.home();
  }
  send('prefs', prefs());
}

function prefs() {
  return {
    sidebarCollapsed: store.get('sidebarCollapsed'),
    collapsedSections: store.get('collapsedSections'),
    favorites: store.get('favorites'),
    favColors: store.get('favColors'),
    favFilter: store.get('favFilter'),
    recent: store.get('recent'),
    deskOpens: store.get('deskOpens'),
    smBoard: store.get('smBoard'),
    sectorSpan: store.get('sectorSpan') || '21',
    sectorMoneySpan: store.get('sectorMoneySpan') || 'w20',
    workspaces: (store.get('workspaces') || []).map(w => ({ name: w.name, tabs: w.urls.length, saved: w.saved })),
    iconOrder: ToolCats.clean(store.get('iconOrder')),
  };
}

// ---------- chart tabs, layouts and snapshots ----------
function newChartTab(symbol) {
  const cur = tabs.currentChart();
  const sym = cleanSymbol(symbol) || (cur && cur.chart && cur.chart.symbol) || '';
  const tf = cur && cur.chart ? cur.chart.tf : '';
  tabs.openChart(sym, { tf });
}
// 1, 2 or 4 charts in the active chart tab (chart.html's own multi-chart layouts).
function chartLayout(n) {
  n = [1, 2, 4].includes(Number(n)) ? Number(n) : 1;
  return tabs.inChart(`(function(){if(typeof window.jhSetLayout!=='function')return 'wait';window.jhSetLayout(${n});return 'ok'})()`);
}
// Turns one of the chart's studies on or off (ids from the chart's own indicator list).
function chartStudy(id, on) {
  const ids = { erev: 1, erevs: 1 };
  if (!ids[id]) return null;
  return tabs.inChart(`(function(){if(typeof window.jhToggleIndicator!=='function')return 'wait';var on=${on === undefined ? '!window.jhIndicatorOn(' + JSON.stringify(id) + ')' : (on ? 'true' : 'false')};window.jhToggleIndicator(${JSON.stringify(id)},on);return on?'on':'off'})()`);
}
function chartVolume() {
  return tabs.inChart(`(function(){if(typeof window.jhSetVol!=='function')return 'wait';window.jhSetVol(!window.volOn);return window.volOn?'on':'off'})()`);
}
// A picture of the page in the active tab: copied to the clipboard and saved in Pictures\JustHodl.
async function snapshot() {
  const t = tabs.active;
  if (!t) return null;
  const img = await t.view.webContents.capturePage();
  if (img.isEmpty()) return null;
  // 2026-12-24: this Electron has no clipboard.writeImage any more, so the picture was neither copied nor saved
  let copied = false;
  try { await clipboard.write([new ClipboardItem({ 'image/png': new Blob([img.toPNG()], { type: 'image/png' }) })]); copied = true; } catch (e) { log('snapshot copy failed', e.message); }
  const dir = path.join(app.getPath('pictures'), 'JustHodl');
  const sym = t.chart && t.chart.symbol ? t.chart.symbol.replace(/[^A-Z0-9.=_-]/gi, '_') + '-' : '';
  const stamp = new Date().toISOString().replace(/[:T]/g, '-').slice(0, 19);
  const file = path.join(dir, `${sym}${stamp}.png`);
  try { fs.mkdirSync(dir, { recursive: true }); fs.writeFileSync(file, img.toPNG()); } catch (e) { log('snapshot save failed', e.message); return { clipboard: copied, file: null }; }
  if (Notification.isSupported()) {
    const n = new Notification({ title: 'Chart picture saved', body: `${copied ? 'Copied to the clipboard and saved' : 'Saved'} as ${path.basename(file)} in Pictures\\JustHodl.` });
    n.on('click', () => shell.showItemInFolder(file));
    n.show();
  }
  return { clipboard: copied, file };
}
function toggleOnTop() {
  const next = !win.isAlwaysOnTop();
  win.setAlwaysOnTop(next);
  store.set('alwaysOnTop', next);
  return next;
}
// ---------- live readings, toasts and workspaces ----------
// Every read the app makes on its own gets a time limit that covers the whole file. Without one, a download that stalls
// keeps its connection for good; a few of those fill the six connections Chromium allows per host, and every later read
// of the data bucket (Watch, boards, the series search) then waits in line behind them (Windows test, 2026-12-18).
// The limit does not trust the abort signal alone: a read still waiting for a connection did not answer the signal in
// the Windows test of 2026-12-19 02:37 UTC, so the series search waited on it for good. The time limit itself fails it.
// Chromium's network service in the app's main process stalled every read for minutes in the Windows test of
// 2026-12-19 (Watch and search alike). After two plain reads in a row run out of time, plain reads go through Node's
// own HTTP client for 10 minutes, then back.
let door = null; // the site's sign-in: the app's own reads carry the cookie its pages were given (door.js)
let netStalls = 0, netNodeUntil = 0;
const nodeFetchAll = typeof globalThis.fetch === 'function' ? globalThis.fetch.bind(globalThis) : null;
function plainFetch(url, opts) {
  if (nodeFetchAll && Date.now() < netNodeUntil) { const { cache, ...rest } = opts || {}; return nodeFetchAll(url, rest); }
  return net.fetch(url, opts);
}
async function limitedFetch(url, init, ms, fetcher) {
  if (!fetcher) {
    try { const r = await limitedFetchOnce(url, init, ms, plainFetch); netStalls = 0; return r; } catch (e) {
      if (e && e.name === 'AbortError' && ++netStalls >= 2 && nodeFetchAll && Date.now() >= netNodeUntil) {
        netStalls = 0; netNodeUntil = Date.now() + 10 * 60 * 1000; log('data reads stalled twice: Node reads them for 10 minutes');
      }
      throw e;
    }
  }
  return limitedFetchOnce(url, init, ms, fetcher);
}
async function limitedFetchOnce(address, options, ms, fetcher) {
  const [url, init] = door ? door.pass(address, options) : [address, options];
  const ac = new AbortController(); let t;
  const late = new Promise((_, no) => { t = setTimeout(() => { ac.abort(); const e = new Error('The operation was aborted'); e.name = 'AbortError'; no(e); }, ms || 30000); });
  late.catch(() => {});
  try {
    const opts = Object.assign({}, init, { signal: ac.signal });
    const r = await Promise.race([fetcher(url, opts), late]);
    const body = [101, 204, 205, 304].includes(r.status) ? null : await Promise.race([r.arrayBuffer(), late]);
    return new Response(body, { status: r.status, statusText: r.statusText, headers: r.headers });
  } finally { clearTimeout(t); }
}
let toolVerdicts = null; // data/tool-verdicts.json, read by the tools category panels
async function fetchDoc(p) {
  for (const url of dataUrls(p)) {
    try {
      const r = await limitedFetch(url + (url.includes('?') ? '&' : '?') + 't=' + Date.now(), { cache: 'no-store' }, 45000);
      if (!r.ok) { log(`data ${url} -> ${r.status}`); continue; }
      // S3 sends .json.gz with Content-Encoding gzip and fetch unpacks it; other hosts may send the raw gzip bytes.
      let buf = Buffer.from(await r.arrayBuffer());
      if (buf[0] === 0x1f && buf[1] === 0x8b) buf = zlib.gunzipSync(buf);
      return JSON.parse(buf.toString('utf8'));
    } catch (e) { log(`data ${url} -> ${e && e.message}`); }
  }
  return null;
}
function toast({ title, body, href, chart }) {
  if (process.env.JH_E2E === '1') shownToasts.push({ title, body, href, chart, at: new Date().toISOString() });
  if (!Notification.isSupported()) return;
  const n = new Notification({ title: String(title || 'JustHodl').slice(0, 120), body: String(body || '').slice(0, 400) });
  n.on('click', () => {
    if (!win) return;
    if (win.isMinimized()) win.restore();
    win.show(); win.focus();
    if (chart) newChartTab(chart);
    else if (href) openItem({ type: 'page', href });
  });
  n.show();
}
async function fetchJson(url) {
  try {
    const r = await limitedFetch(url, { cache: 'no-store' }, 20000);
    if (!r.ok) { log(`price ${url.split('?')[0]} -> ${r.status}`); return null; }
    return await r.json();
  } catch (e) { log(`price ${url.split('?')[0]} -> ${e && e.message}`); return null; }
}
// chart.html keeps its alerts in the site's local storage. The app reads them from a loaded chart page.
function chartPage() {
  const list = tabs ? [tabs.chart, ...tabs.tabs.filter(t => t.chart && !t.pinned)] : [];
  return list.find(t => t && !t.view.webContents.isLoading() && /\/chart\.html/.test(t.view.webContents.getURL() || '') && classify(t.view.webContents.getURL()) === 'app') || null;
}
async function readChartAlerts() {
  const t = chartPage();
  if (!t) return null;
  try {
    const raw = await t.view.webContents.executeJavaScript(`(function(){try{return localStorage.getItem(${JSON.stringify(CHART_KEY)})}catch(e){return undefined}})()`, true);
    if (raw === undefined) return null;
    if (!raw) return [];
    const arr = JSON.parse(raw);
    return Array.isArray(arr) ? arr : null;
  } catch (e) { return null; }
}
async function writeChartAlerts(fn) {
  const t = chartPage();
  const arr = await readChartAlerts();
  if (!t || !arr) return;
  const next = fn(arr);
  await t.view.webContents.executeJavaScript(`(function(){try{localStorage.setItem(${JSON.stringify(CHART_KEY)},${JSON.stringify(JSON.stringify(next))});return true}catch(e){return false}})()`, true);
}
// Colour tags (Khalid 2026-12-21): kept in the site's chart watchlist document, read and written through a loaded chart page.
async function readColorTags() {
  const t = chartPage();
  if (!t) return null;
  try { return await t.view.webContents.executeJavaScript(colorTags.jsGet(), true); } catch (e) { return null; }
}
async function writeColorTag(item, color) {
  const t = chartPage();
  if (!t) return null;
  let r = null;
  for (let i = 0; i < 20; i++) {   // the chart page loads jh-color-tags.js a moment after the watchlist
    try { r = await t.view.webContents.executeJavaScript(colorTags.jsSet(item, color), true); } catch (e) { r = null; }
    if (r !== 'wait') break;
    await new Promise(res => setTimeout(res, 300));
  }
  return r === true ? readColorTags() : null;
}
// The symbols the open chart pages are showing (each page watches its own symbol's alerts).
function chartSymbols() {
  if (!tabs) return [];
  return [tabs.chart, ...tabs.tabs].filter(t => t && t.chart && t.chart.symbol && !t.view.webContents.isLoading()).map(t => cleanSymbol(t.chart.symbol)).filter(Boolean);
}
// The symbol on the chart in view, for the "new alert" form.
function currentSymbol() {
  const t = tabs && tabs.currentChart();
  if (!t) return '';
  if (t.chart && t.chart.symbol) return cleanSymbol(t.chart.symbol);
  const m = /[#&?]s=([^&]+)/.exec(t.view.webContents.getURL() || '');
  return m ? cleanSymbol(decodeURIComponent(m[1])) : '';
}
// "This stock": the engines' read on the symbol of the chart in view, refreshed when that symbol changes.
function followChartSymbol() {
  if (!symbolBrief || !tabs) return;
  // A page opened from the brief (or any other page) keeps the brief of the last chart looked at.
  const a = tabs.active;
  if (briefFor && a && !a.chart) return;
  const sym = currentSymbol();
  if (sym === briefFor) return;
  briefFor = sym;
  symbolBrief.show(sym).catch((e) => log(`brief ${sym} -> ${e && e.message}`));
  if (stockRead) stockRead.show(sym).catch((e) => log(`stock read ${sym} -> ${e && e.message}`));
}
function saveWorkspace(name) {
  const ws = WS.fromTabs(name || WS.nextName(store.get('workspaces')), tabs.state(), classify);
  if (!ws) return null;
  store.set('workspaces', WS.save(store.get('workspaces'), ws));
  send('prefs', prefs());
  return ws.name;
}
function openWorkspace(name) {
  const ws = WS.find(store.get('workspaces'), name);
  if (!ws) return false;
  for (const t of tabs.state().tabs) if (!t.pinned) tabs.close(t.id);
  const main = tabs.chart;
  if (main && ws.chart && toSiteUrl(ws.chart) !== main.view.webContents.getURL()) main.view.webContents.loadURL(toSiteUrl(ws.chart)).catch(() => {});
  const made = ws.urls.map(u => tabs.create(u, { activate: false }));
  const pick = made[ws.active] || null;
  tabs.activate(pick ? pick.id : 'chart');
  store.set('workspaces', WS.save(store.get('workspaces'), ws));   // most recently used on top
  send('prefs', prefs());
  return true;
}
function removeWorkspace(name) {
  store.set('workspaces', WS.remove(store.get('workspaces'), name));
  send('prefs', prefs());
}
function workspaceMenu() {
  const list = store.get('workspaces') || [];
  return [
    { label: 'Save the open tabs as a workspace…', click: () => send('ws:ask', {}) },
    { type: 'separator' },
    ...(list.length ? list.map(w => ({ label: `${w.name}  (${w.urls.length + 1} tabs)`, click: () => openWorkspace(w.name) })) : [{ label: 'No saved workspaces yet', enabled: false }]),
    ...(list.length ? [{ type: 'separator' }, { label: 'Delete a workspace', submenu: list.map(w => ({ label: w.name, click: () => removeWorkspace(w.name) })) }] : []),
  ];
}
function alertsMenu() {
  const st = watcher ? watcher.state() : { notify: {}, remindScope: 'us' };
  const { READINGS } = require('./watch');
  return [
    { label: 'Toast when a reading changes', enabled: false },
    ...READINGS.map(r => ({ label: r.title, type: 'checkbox', checked: st.notify[r.id] !== false, click: (mi) => watcher && watcher.setNotify(r.id, mi.checked) })),
    { type: 'separator' },
    { label: 'Reminder 15 minutes before high-impact releases', enabled: false },
    { label: 'US releases and the Fed', type: 'radio', checked: st.remindScope === 'us', click: () => watcher && watcher.setRemindScope('us') },
    { label: 'Every country in the calendar', type: 'radio', checked: st.remindScope === 'all', click: () => watcher && watcher.setRemindScope('all') },
    { label: 'No reminders', type: 'radio', checked: st.remindScope === 'off', click: () => watcher && watcher.setRemindScope('off') },
    { type: 'separator' },
    { label: 'Smart money turns to buying or selling on a stock you chart or have an alert on', type: 'checkbox', checked: store.get('smTurnToasts') !== false, click: (mi) => store.set('smTurnToasts', mi.checked) },
    { type: 'separator' },
    { label: 'Price alerts (checked every minute, in the background)', enabled: false },
    { label: 'New price alert…', click: () => askAlert() },
    { label: 'Check prices now', click: () => priceAlerts && priceAlerts.check().catch(() => {}) },
    { label: 'Clear the alerts that were hit', enabled: !!(priceAlerts && priceAlerts.list().some(a => a.fired)), click: () => priceAlerts && priceAlerts.clearHit() },
  ];
}
function askAlert(forSym) {
  closePalette();
  const sym = (forSym && cleanSymbol(forSym)) || currentSymbol();
  const p = priceAlerts && sym && priceAlerts.prices[sym];
  send('pa:ask', { sym, px: p ? p.px : null });
}

function chartMenu() {
  return [
    { label: 'New chart tab', accelerator: 'CmdOrCtrl+T', click: () => newChartTab() },
    { label: 'Layout', submenu: [
      { label: 'One chart', accelerator: 'Alt+1', click: () => chartLayout(1) },
      { label: 'Two charts side by side', accelerator: 'Alt+2', click: () => chartLayout(2) },
      { label: 'Four charts', accelerator: 'Alt+4', click: () => chartLayout(4) },
    ] },
    { type: 'separator' },
    { label: 'Early reversal radar on the chart', click: () => chartStudy('erev') },
    { label: 'Reversal score pane', click: () => chartStudy('erevs') },
    { label: 'Volume on or off', click: () => chartVolume() },
    { type: 'separator' },
    { label: 'Picture of this page', accelerator: 'CmdOrCtrl+Shift+S', click: () => snapshot() },
  ];
}

// ---------- the search palette (a see-through view on top of the pages) ----------
function ensurePalette() {
  if (palette) return palette;
  palette = new WebContentsView({
    webPreferences: { preload: PRELOAD_SHELL, contextIsolation: true, nodeIntegration: false, sandbox: true },
  });
  palette.setBackgroundColor('#00000000');
  palette.webContents.loadFile(path.join(RENDERER, 'palette.html'));
  palette.webContents.on('before-input-event', (e, input) => { if (handleKey(input, 'palette')) e.preventDefault(); });
  return palette;
}

function openPalette(mode = 'all', query = '') {
  ensurePalette();
  const [w, h] = win.getContentSize();
  win.contentView.addChildView(palette); // (re)adding puts it on top
  palette.setBounds({ x: 0, y: 0, width: w, height: h });
  paletteOpen = true;
  tabs.overlayOpen = true;
  const show = () => {
    palette.webContents.send('palette:open', { mode, query, index: catalog.index, prefs: prefs(), tabs: tabs.state() });
    palette.webContents.focus();
  };
  if (palette.webContents.isLoading()) palette.webContents.once('did-finish-load', show); else show();
  send('palette', { open: true });
}

function closePalette() {
  if (!palette || !paletteOpen) return;
  paletteOpen = false;
  tabs.overlayOpen = false;
  try { win.contentView.removeChildView(palette); } catch (e) { /* ignore */ }
  const t = tabs.active;
  if (t) t.view.webContents.focus();
  send('palette', { open: false });
}

// ---------- keyboard ----------
function handleKey(input, where) {
  if (input.type !== 'keyDown') return false;
  const mod = process.platform === 'darwin' ? input.meta : input.control;
  const k = String(input.key || '').toLowerCase();
  if (mod && !input.shift && (k === 'k' || k === 'p')) { paletteOpen && where === 'palette' ? closePalette() : openPalette('all'); return true; }
  if (mod && !input.shift && k === 't') { if (where === 'palette') closePalette(); newChartTab(); return true; }
  if (mod && input.shift && k === 's') { snapshot(); return true; }
  if (input.alt && !mod && (k === '1' || k === '2' || k === '4')) { chartLayout(Number(k)); return true; }
  if (mod && input.shift && k === 'e') { openPalette('engines'); return true; }
  if (mod && input.shift && k === 'd') { openPalette('desks'); return true; }
  if (where === 'palette') return false;
  if (mod && k === 'w') { const t = tabs.active; if (t && !t.pinned) tabs.close(t.id); else tabs.closeChartDesk(); return true; }
  if (mod && k === 'tab') { tabs.cycle(input.shift ? -1 : 1); return true; }
  if (mod && /^[1-9]$/.test(k)) { tabs.nth(Number(k)); return true; }
  if ((mod && k === 'r') || k === 'f5') { tabs.reload(input.shift || (mod && k === 'f5')); return true; }
  if (input.alt && k === 'arrowleft') { tabs.back(); return true; }
  if (input.alt && k === 'arrowright') { tabs.forward(); return true; }
  if (mod && k === 'b') { toggleSidebar(); return true; }
  if (mod && k === 'h') { tabs.home(); return true; }
  if (mod && (k === '=' || k === '+')) { tabs.zoom(1); return true; }
  if (mod && k === '-') { tabs.zoom(-1); return true; }
  if (mod && k === '0') { tabs.zoom(0); return true; }
  if (k === 'f11') { win.setFullScreen(!win.isFullScreen()); return true; }
  if (mod && input.shift && k === 'i') { tabs.devtools(); return true; }
  return false;
}

function toggleSidebar(force) {
  const next = typeof force === 'boolean' ? force : !store.get('sidebarCollapsed');
  store.set('sidebarCollapsed', next);
  layout();
  send('prefs', prefs());
}

// ---------- window ----------
function createWindow() {
  const b = store.get('bounds') || {};
  const isMac = process.platform === 'darwin';
  win = new BrowserWindow({
    width: b.width || 1600, height: b.height || 960, x: b.x, y: b.y,
    minWidth: 1024, minHeight: 640,
    show: false,
    title: 'JustHodl',
    backgroundColor: '#000000',
    icon: path.join(ROOT, '..', 'build', 'icon.png'),
    titleBarStyle: isMac ? 'hiddenInset' : 'hidden',
    titleBarOverlay: isMac ? false : { color: '#000000', symbolColor: '#aab3c2', height: LAYOUT.topbar },
    webPreferences: { preload: PRELOAD_SHELL, contextIsolation: true, nodeIntegration: false, sandbox: true },
  });
  if (!isMac) Menu.setApplicationMenu(null);
  win.loadFile(path.join(RENDERER, 'shell.html'));
  win.webContents.on('before-input-event', (e, input) => { if (handleKey(input, 'shell')) e.preventDefault(); });
  // the mouse's side buttons go back and forward, as in a browser (Windows sends them to the window as app commands)
  win.on('app-command', (e, cmd) => { if (!tabs) return; if (cmd === 'browser-backward') tabs.back(); else if (cmd === 'browser-forward') tabs.forward(); });
  win.webContents.setWindowOpenHandler(() => ({ action: 'deny' }));
  win.webContents.on('will-navigate', (e) => e.preventDefault());

  win.once('ready-to-show', () => {
    if (store.get('maximized')) win.maximize();
    if (store.get('alwaysOnTop')) win.setAlwaysOnTop(true);
    win.show();
  });
  const saveBounds = () => {
    if (!win || win.isDestroyed()) return;
    store.set('maximized', win.isMaximized());
    if (!win.isMaximized() && !win.isMinimized() && !win.isFullScreen()) store.set('bounds', win.getBounds());
  };
  win.on('resize', () => { layout(); saveBounds(); });
  win.on('move', saveBounds);
  win.on('enter-full-screen', layout);
  win.on('leave-full-screen', layout);
  win.on('close', () => { saveBounds(); store.flush(); });
  win.on('closed', () => { win = null; if (videos) videos.dispose(); });   // a hidden video window must not keep the app open
}

function startTabs(ses, xSes) {
  const homeUrl = toSiteUrl((catalog.index && catalog.index.home && catalog.index.home.href) || '/chart.html');
  tabs = new Tabs({
    win, session: ses, xSession: xSes, pagePreload: PRELOAD_PAGE, offlineFile: path.join(RENDERER, 'offline.html'),
    store, homeUrl, getBounds: pageBounds, log, freeGb: () => require('node:os').freemem() / 1073741824,
    onState: (s) => { send('tabs', withQuotes(s)); followChartSymbol(); if (tabQuotes) tabQuotes.nudge(); },
    onKey: (input) => handleKey(input, 'page'),
    onSignIn: () => { if (link) link.ask(); },
  });
  // After the app updated itself it comes back on the same chart (symbol and settings live in the address).
  const resume = store.get('resumeChart');
  if (resume) store.set('resumeChart', null);
  const chartUrl = resume && classify(resume) === 'app' && /\/chart\.html/.test(resume) ? resume : homeUrl;
  tabs.create(chartUrl, { pinned: true, id: 'chart', title: 'Chart', activate: true });
  const saved = (store.get('tabs') || []).filter(u => ['app', 'x'].includes(classify(u))).slice(0, 12);
  const ai = store.get('activeTab') || 0, titles = store.get('tabTitles') || {};
  // Only the tab he was on opens at once; the others rest, with their names, until he clicks them (they used to all open together).
  const created = saved.map((u, i) => tabs.create(u, { activate: false, asleep: i !== ai - 1, title: titles[u] || '' }));
  if (ai > 0 && created[ai - 1]) tabs.activate(created[ai - 1].id);
  if (process.env.JH_E2E !== '1') tabs.startResting();
  layout();
}

// ---------- IPC ----------
function fromAppShell(e) {
  return (win && e.sender === win.webContents) || (palette && e.sender === palette.webContents);
}
function fromSitePage(e) {
  try { return classify(e.senderFrame.url) === 'app'; } catch (x) { return false; }
}

// A site path a page may star: /name.html, a folder path, or GO's chart functions (/chart.html?fn=GP). Nothing else.
function favPagePath(p) {
  p = String(p || '');
  if (p.length > 160 || p.indexOf('//') >= 0 || p.indexOf('..') >= 0) return '';
  return /^\/[A-Za-z0-9._~\/-]*(\?fn=[A-Z0-9]{1,12})?$/.test(p) ? p : '';
}
function pageFavs() {
  const f = store.get('favorites') || [], c = store.get('favColors') || {};
  const ids = f.filter(id => typeof id === 'string' && id.indexOf('page:') === 0), cols = {};
  ids.forEach(id => { if (c[id]) cols[id] = c[id]; });
  return { favorites: ids, favColors: cols };
}

function wireIpc() {
  ipcMain.handle('app:init', (e) => {
    if (!fromAppShell(e)) return null;
    return {
      index: catalog.index, indexSource: catalog.source, tabs: withQuotes(tabs.state()), prefs: prefs(),
      version: app.getVersion(), platform: process.platform, update: updateStatus, layout: LAYOUT, site: SITE,
      watch: watcher ? watcher.state() : null, tape: watcher ? watcher.tape : null,
      alerts: priceAlerts ? priceAlerts.state() : null,
      brief: symbolBrief ? symbolBrief.state() : null,
      stockRead: stockRead ? stockRead.state() : null,
      boards: smartBoards ? smartBoards.state() : null,
      sectors: sectorBoard ? sectorBoard.state() : null,
      markets: marketPulse ? marketPulse.state() : null,
      movers: dayMovers ? dayMovers.state() : null,
      toolVerdicts,
    };
  });
  ipcMain.on('watch:refresh', (e) => { if (fromAppShell(e) && watcher) { watcher.refreshWatch().catch(() => {}); watcher.refreshTape().catch(() => {}); watcher.refreshCalendar().catch(() => {}); watcher.refreshFeeds().catch(() => {}); } });
  ipcMain.on('watch:alerts', (e) => { if (fromAppShell(e)) Menu.buildFromTemplate(alertsMenu()).popup({ window: win }); });
  ipcMain.on('pa:add', (e, a) => { if (fromAppShell(e) && priceAlerts && a && typeof a === 'object') priceAlerts.add({ sym: String(a.sym || ''), price: a.price, dir: String(a.dir || '') }); });
  ipcMain.on('pa:remove', (e, id) => { if (fromAppShell(e) && priceAlerts) priceAlerts.remove(String(id || '')).catch(() => {}); });
  ipcMain.on('pa:clear', (e) => { if (fromAppShell(e) && priceAlerts) priceAlerts.clearHit().catch(() => {}); });
  ipcMain.on('pa:check', (e) => { if (fromAppShell(e) && priceAlerts) priceAlerts.check().catch(() => {}); });
  ipcMain.on('pa:ask', (e, sym) => { if (fromAppShell(e)) askAlert(typeof sym === 'string' ? sym : ''); });
  ipcMain.handle('library:search', (e, q, opts) => (fromAppShell(e) && seriesLibrary ? seriesLibrary.search(q, opts && typeof opts === 'object' ? opts : {}) : null));
  ipcMain.handle('library:info', (e) => (fromAppShell(e) && seriesLibrary ? seriesLibrary.info() : null));
  // A series from the search library: a new chart tab with it, or onto the chart in view.
  ipcMain.on('chart:series', (e, id, how) => {
    if (!fromAppShell(e)) return;
    const s = cleanSeriesId(id);
    if (!s) return;
    closePalette();
    if (how === 'show') { tabs.inChart(`(function(){if(typeof window.jhGoSymbol==='function'){window.jhGoSymbol(${JSON.stringify(s)});return 'ok'}return 'wait'})()`); return; }
    const cur = tabs.currentChart();
    tabs.create(seriesUrl(s, cur && cur.chart ? cur.chart.tf : ''), { activate: true });
  });
  // A dataset from the search library opens its page in the data library.
  ipcMain.on('library:dataset', (e, id) => {
    if (!fromAppShell(e)) return;
    const s = cleanSeriesId(id);
    if (!s) return;
    closePalette();
    tabs.open(datasetHref(s), { newTab: true });
  });
  ipcMain.handle('symbols:list', (e, have) => (fromAppShell(e) && symbolIndex ? symbolIndex.payload(typeof have === 'number' ? have : 0) : null));
  ipcMain.on('boards:refresh', (e) => { if (fromAppShell(e) && smartBoards) smartBoards.refresh().catch(() => {}); });
  ipcMain.on('markets:refresh', (e) => { if (fromAppShell(e) && marketPulse) marketPulse.refresh().catch(() => {}); });
  ipcMain.on('sectors:refresh', (e) => { if (fromAppShell(e) && sectorBoard) sectorBoard.refresh().catch(() => {}); });
  ipcMain.on('pref:sectorMoneySpan', (e, v) => { if (fromAppShell(e) && /^(w5|w20|w60|inst)$/.test(String(v || ''))) { store.set('sectorMoneySpan', String(v)); send('prefs', prefs()); } });
  ipcMain.on('pref:sectorSpan', (e, v) => { if (fromAppShell(e) && /^(1|5|21|63|126)$/.test(String(v || ''))) { store.set('sectorSpan', String(v)); send('prefs', prefs()); } });
  ipcMain.on('pref:smBoard', (e, v) => { if (fromAppShell(e) && /^[a-z]{1,12}$/.test(String(v || ''))) { store.set('smBoard', String(v)); send('prefs', prefs()); } });
  ipcMain.on('brief:refresh', (e) => { if (fromAppShell(e) && symbolBrief) { symbolBrief.refresh().catch(() => {}); if (stockRead) stockRead.refresh().catch(() => {}); } });
  ipcMain.on('ws:save', (e, name) => { if (fromAppShell(e)) saveWorkspace(WS.cleanName(name)); });
  ipcMain.on('ws:open', (e, name) => { if (fromAppShell(e)) { closePalette(); openWorkspace(String(name || '')); } });
  ipcMain.on('ws:remove', (e, name) => { if (fromAppShell(e)) removeWorkspace(String(name || '')); });
  ipcMain.on('ws:ask', (e) => { if (fromAppShell(e)) { closePalette(); send('ws:ask', {}); } });
  ipcMain.on('nav:open', (e, item, opts) => { if (fromAppShell(e)) { closePalette(); openItem(item, opts || {}); } });
  ipcMain.on('tab:activate', (e, id) => { if (fromAppShell(e)) { closePalette(); tabs.activate(id); } });
  ipcMain.on('tab:close', (e, id) => { if (fromAppShell(e)) tabs.close(id); });
  ipcMain.on('tab:move', (e, id, to) => { if (fromAppShell(e)) tabs.move(id, to); });
  // Khalid 2026-12-31: when the tabs no longer fit, a button at the end of the strip lists every open tab, with its change.
  ipcMain.on('tab:list', (e) => {
    if (!fromAppShell(e)) return;
    const st = withQuotes(tabs.state());
    const items = (st.tabs || []).map((t) => {
      const q = t.q, ch = q && q.chgPct != null ? ` ${q.chgPct > 0 ? '+' : ''}${Number(q.chgPct).toFixed(2)}%` : '';
      const name = t.symbol ? `${t.symbol}${t.tf ? ' ' + t.tf : ''}${ch}` : (t.pinned ? 'Chart' : (t.title || t.url));
      return { label: String(name).slice(0, 80), type: 'radio', checked: t.id === st.active, click: () => { closePalette(); tabs.activate(t.id); } };
    });
    if (items.length) Menu.buildFromTemplate(items).popup({ window: win });
  });
  ipcMain.on('tab:menu', (e, id) => {
    if (!fromAppShell(e)) return;
    const t = tabs.get(id);
    if (!t) return;
    Menu.buildFromTemplate([
      { label: 'Reload', click: () => t.view.webContents.reload() },
      { label: 'Duplicate', click: () => tabs.create(t.url) },
      { label: 'Open in browser', click: () => shell.openExternal(t.url).catch(() => {}) },
      { type: 'separator' },
      { label: 'Close tab', enabled: !t.pinned, click: () => tabs.close(t.id) },
      { label: 'Close other tabs', click: () => tabs.tabs.filter(x => !x.pinned && x.id !== t.id).map(x => x.id).forEach(i => tabs.close(i)) },
    ]).popup({ window: win });
  });
  ipcMain.on('nav:back', (e) => { if (fromAppShell(e)) tabs.back(); });
  ipcMain.on('nav:forward', (e) => { if (fromAppShell(e)) tabs.forward(); });
  ipcMain.on('nav:reload', (e) => { if (fromAppShell(e)) tabs.reload(false); });
  ipcMain.on('nav:home', (e) => { if (fromAppShell(e)) tabs.home(); });
  ipcMain.on('ui:sidebar', (e, collapsed) => { if (fromAppShell(e)) toggleSidebar(!!collapsed); });
  // Khalid 2026-12-19: icons dragged into a new order in the left bar (or "Default icon order", an empty order).
  ipcMain.on('ui:iconOrder', (e, o) => { if (!fromAppShell(e) || !o) return; store.set('iconOrder', ToolCats.clean(o)); send('prefs', prefs()); });
  ipcMain.on('ui:qpanel', (e, width) => { if (!fromAppShell(e)) return; const w = Math.max(0, Math.min(480, Math.round(Number(width) || 0))); if (w !== quickPanelW) { quickPanelW = w; layout(); } });
  ipcMain.on('ui:watchpanel', (e, width) => { if (!fromAppShell(e)) return; const w = Math.max(0, Math.min(480, Math.round(Number(width) || 0))); if (w !== watchPanelW) { watchPanelW = w; layout(); } });
  ipcMain.handle('watchicons:get', (e) => (fromAppShell(e) ? WatchRail.tidy(store.get('watchIcons')) : null));
  ipcMain.on('watchicons:set', (e, o) => { if (!fromAppShell(e) || !o) return; const n = WatchRail.tidy(o); if (n.ts >= WatchRail.tidy(store.get('watchIcons')).ts) store.set('watchIcons', n); });
  ipcMain.handle('names:get', (e) => (fromAppShell(e) ? Names.tidy(store.get('names')) : null));
  ipcMain.handle('watchlists:get', async (e) => (fromAppShell(e) ? fetchDoc('data/watch-barometers.json') : null));
  ipcMain.on('ui:section', (e, id, collapsed) => {
    if (!fromAppShell(e)) return;
    const s = new Set(store.get('collapsedSections') || []);
    if (collapsed) s.add(id); else s.delete(id);
    store.set('collapsedSections', [...s]);
  });
  ipcMain.handle('fav:toggle', (e, id) => { if (!fromAppShell(e)) return null; store.toggleFavorite(String(id)); send('prefs', prefs()); return prefs(); });
  ipcMain.handle('fav:color', (e, id, color) => { if (!fromAppShell(e) || typeof id !== 'string') return null; store.setFavoriteColor(id, String(color || '')); send('prefs', prefs()); return prefs(); });
  ipcMain.handle('fav:remove', (e, id) => { if (!fromAppShell(e) || typeof id !== 'string') return null; store.removeFavorite(id); send('prefs', prefs()); return prefs(); });
  ipcMain.handle('fav:move', (e, id, how) => {
    if (!fromAppShell(e) || typeof id !== 'string') return null;
    const h = how === -1 || how === 1 ? how : how && typeof how.target === 'string' ? { target: how.target, after: !!how.after } : null;
    if (h !== null) store.moveFavorite(id, h);
    send('prefs', prefs()); return prefs();
  });
  ipcMain.handle('fav:filter', (e, v) => { if (!fromAppShell(e)) return null; store.setFavoriteFilter(String(v || '')); send('prefs', prefs()); return prefs(); });
  ipcMain.on('pref:deskOpens', (e, v) => { if (fromAppShell(e) && (v === 'chart' || v === 'tab')) { store.set('deskOpens', v); send('prefs', prefs()); } });
  ipcMain.on('palette:open', (e, mode, q) => { if (fromAppShell(e)) openPalette(mode || 'all', q || ''); });
  ipcMain.on('palette:close', (e) => { if (fromAppShell(e)) closePalette(); });
  ipcMain.on('update:install', (e) => { if (fromAppShell(e)) updater.install(); });
  ipcMain.on('update:check', (e) => { if (fromAppShell(e)) updater.check(); });
  ipcMain.on('index:refresh', (e) => { if (fromAppShell(e)) catalog.refresh(); });
  ipcMain.on('chart:new', (e, symbol) => { if (fromAppShell(e)) { closePalette(); newChartTab(symbol); } });
  ipcMain.handle('ctag:get', async (e) => (fromAppShell(e) ? readColorTags() : null));
  ipcMain.handle('ctag:set', async (e, item, color) => {
    if (!fromAppShell(e)) return null;
    const it = colorTags.cleanItem(item), c = colorTags.cleanColor(color);
    if (!it || c === null) return null;
    return writeColorTag(it, c);
  });
  // Opens that colour's list in the chart's watchlist (the chart tab comes to the front)
  ipcMain.on('ctag:open', (e, color) => {
    if (!fromAppShell(e) || !colorTags.isColor(color)) return;
    closePalette();
    tabs.inChart(colorTags.jsOpen(color));
  });
  ipcMain.on('chart:show', (e, symbol) => {
    if (!fromAppShell(e)) return;
    closePalette();
    const sym = cleanSymbol(symbol);
    if (sym) tabs.inChart(`(function(){if(typeof window.jhGoSymbol==='function'){window.jhGoSymbol(${JSON.stringify(sym)});return 'ok'}return 'wait'})()`);
  });
  ipcMain.on('chart:layout', (e, n) => { if (fromAppShell(e)) chartLayout(n); });
  ipcMain.on('chart:menu', (e) => { if (fromAppShell(e)) Menu.buildFromTemplate(chartMenu()).popup({ window: win }); });
  ipcMain.on('app:menu', (e) => {
    if (!fromAppShell(e)) return;
    Menu.buildFromTemplate([
      // Khalid 2027-01-01: back, forward and reload left the corner above the menu; they live here, on right-click and on keys
      { label: 'Back', accelerator: 'Alt+Left', enabled: !!(tabs.active && tabs.active.view.webContents.navigationHistory.canGoBack()), click: () => tabs.back() },
      { label: 'Forward', accelerator: 'Alt+Right', enabled: !!(tabs.active && tabs.active.view.webContents.navigationHistory.canGoForward()), click: () => tabs.forward() },
      { label: 'Reload', accelerator: 'CmdOrCtrl+R', click: () => tabs.reload(false) },
      { type: 'separator' },
      { label: 'Search everything…', accelerator: 'CmdOrCtrl+K', click: () => openPalette('all') },
      { label: 'All chart desks', click: () => openPalette('desks') },
      { label: 'All pages', click: () => openPalette('pages') },
      { label: 'All engines', click: () => openPalette('engines') },
      { type: 'separator' },
      { label: 'Chart', submenu: chartMenu() },
      { label: 'Workspaces', submenu: workspaceMenu() },
      { label: 'Alerts and reminders', submenu: alertsMenu() },
      { label: 'My AI model: coding practice', submenu: codingMenu() },
      { label: 'Keep the window on top', type: 'checkbox', checked: win.isAlwaysOnTop(), click: () => toggleOnTop() },
      { type: 'separator' },
      { label: 'Chart desks open', submenu: [
        { label: 'Inside the chart', type: 'radio', checked: store.get('deskOpens') !== 'tab', click: () => { store.set('deskOpens', 'chart'); send('prefs', prefs()); } },
        { label: 'In their own tab', type: 'radio', checked: store.get('deskOpens') === 'tab', click: () => { store.set('deskOpens', 'tab'); send('prefs', prefs()); } },
      ] },
      { label: 'Refresh the menu', click: () => catalog.refresh() },
      { label: 'Check for app updates', enabled: app.isPackaged, click: () => updater.check() },
      { type: 'separator' },
      { label: 'Zoom in', accelerator: 'CmdOrCtrl+=', click: () => tabs.zoom(1) },
      { label: 'Zoom out', accelerator: 'CmdOrCtrl+-', click: () => tabs.zoom(-1) },
      { label: 'Actual size', accelerator: 'CmdOrCtrl+0', click: () => tabs.zoom(0) },
      { label: 'Full screen', accelerator: 'F11', click: () => win.setFullScreen(!win.isFullScreen()) },
      { type: 'separator' },
      { label: 'Open justhodl.ai in browser', click: () => shell.openExternal(SITE) },
      { label: 'Show the app log', click: () => shell.openPath(LOG_FILE()) },
      { label: `About JustHodl ${app.getVersion()}`, click: () => dialog.showMessageBox(win, { type: 'info', title: 'JustHodl', message: `JustHodl desktop ${app.getVersion()}`, detail: `Electron ${process.versions.electron} · Chrome ${process.versions.chrome}\nMenu: ${catalog.source}, ${catalog.index ? catalog.index.generated_at : 'none'}` }) },
      { label: 'Quit', accelerator: 'CmdOrCtrl+Q', click: () => app.quit() },
    ]).popup({ window: win });
  });

  // From site pages (only pages on justhodl.ai): desktop notifications and opening things in the app.
  ipcMain.on('page:notify', (e, title, body) => {
    if (!fromSitePage(e) || !Notification.isSupported()) return;
    const n = new Notification({ title: String(title || 'JustHodl').slice(0, 120), body: String(body || '').slice(0, 400) });
    n.on('click', () => { if (win) { win.show(); win.focus(); } });
    n.show();
  });
  ipcMain.on('page:link', (e) => { if (fromSitePage(e) && link) link.ask(); });
  ipcMain.on('page:nosession', (e) => { if (fromSitePage(e) && link) link.pageWithout(); });
  ipcMain.handle('page:favs', (e) => (fromSitePage(e) ? pageFavs() : null));
  // The site's side drawer keeps the same icon order in his account; the newer copy wins both ways.
  ipcMain.handle('page:iconOrder', (e) => (fromSitePage(e) ? ToolCats.clean(store.get('iconOrder')) : null));
  ipcMain.handle('page:setIconOrder', (e, o) => {
    if (!fromSitePage(e) || !o) return null;
    const next = ToolCats.clean(o), cur = ToolCats.clean(store.get('iconOrder'));
    if (next.ts > cur.ts && next.ts <= Date.now() + 86400000) { store.set('iconOrder', next); send('prefs', prefs()); }
    return ToolCats.clean(store.get('iconOrder'));
  });
  ipcMain.handle('page:names', (e) => (fromSitePage(e) ? Names.tidy(store.get('names')) : null));
  ipcMain.handle('page:setNames', (e, o) => {
    if (!fromSitePage(e) || !o) return null;
    const cur = Names.tidy(store.get('names')), next = Names.merge(cur, o);
    if (!Names.same(cur, next)) { store.set('names', next); send('names', next); }
    return next;
  });
  ipcMain.handle('page:watchIcons', (e) => (fromSitePage(e) ? WatchRail.tidy(store.get('watchIcons')) : null));
  ipcMain.handle('page:setWatchIcons', (e, o) => {
    if (!fromSitePage(e) || !o) return null;
    const next = WatchRail.tidy(o), cur = WatchRail.tidy(store.get('watchIcons'));
    if (next.ts > cur.ts && next.ts <= Date.now() + 86400000) { store.set('watchIcons', next); send('watchicons', next); }
    return WatchRail.tidy(store.get('watchIcons'));
  });
  ipcMain.handle('page:fav', (e, p, color) => {
    if (!fromSitePage(e)) return null;
    const path = favPagePath(p);
    if (!path) return null;
    const id = 'page:' + path;
    if (color === null) store.removeFavorite(id);
    else store.setFavoriteColor(id, String(color || ''));
    send('prefs', prefs());
    return pageFavs();
  });
  ipcMain.on('page:full', (e, on) => {
    if (!fromSitePage(e)) return;
    const wc = e.sender;
    if (on) {
      fullViewWc = wc;
      const off = () => { if (fullViewWc === wc) { fullViewWc = null; layout(); } };
      wc.once('did-navigate', off);
      wc.once('destroyed', () => { if (fullViewWc === wc) fullViewWc = null; });
    } else if (fullViewWc === wc) fullViewWc = null;
    layout();
  });
  ipcMain.on('page:open', (e, what) => {
    if (!fromSitePage(e) || !what) return;
    if (what.desk) openItem({ type: 'desk', key: String(what.desk) }, { newTab: !!what.newTab });
    else if (what.path) openItem({ type: 'page', href: String(what.path) }, { newTab: !!what.newTab });
    else if (what.chart && cleanSymbol(what.chart)) tabs.openChart(cleanSymbol(what.chart), { activate: what.background !== true });
  });
}

// ---------- YouTube videos written out (videos.js), asked for by the Brain page ----------
let videos = null, videoQueue = null, youtube = null;
function wireVideos() {
  ipcMain.handle('page:video', (e, id, opt) => {
    if (!fromSitePage(e) || !VIDEO_ID.test(String(id))) return null;
    const wc = e.sender, tell = (at) => { if (!wc.isDestroyed()) wc.send('page:video:at', at); };
    const p = videos.read(String(id), { listen: !(opt && opt.listen === false) }, tell);
    p.then(() => setTimeout(() => videoQueue.look(), 90 * 1000));   // its check comes then, and the page that asked was closed before it saved: the list still has it
    return p;
  });
  ipcMain.on('page:video:stop', (e, id) => { if (fromSitePage(e)) videos.stop(String(id)); });
  ipcMain.handle('page:videos', (e) => (fromSitePage(e) ? videos.state() : null));
  ipcMain.handle('page:youtube', (e) => { if (!fromSitePage(e)) return null; const wc = e.sender; return youtube.connect((text) => { if (!wc.isDestroyed()) wc.send('page:youtube:at', text); }); });
  ipcMain.handle('page:videos:find', (e, q) => (fromSitePage(e) && String(q || '').trim().length > 1 ? videos.find(String(q).trim()) : null));
  ipcMain.on('page:videos:look', (e) => { if (fromSitePage(e)) videoQueue.look(true); });              // a playlist was just ticked
}

// ---------- the coding AI's practice on this computer (coding.js); its switch is on the My AI model page and in the app's menu ----------
let staying = null;
function keepAwake(on) { const want = !!on && !powerMonitor.isOnBatteryPower(); if (want && staying === null) staying = powerSaveBlocker.start('prevent-app-suspension'); else if (!want && staying !== null) { powerSaveBlocker.stop(staying); staying = null; } }
let coding = null, battery = { on: false, level: null };
async function readBattery() {   // Windows tells a window how full the battery is; a computer without one counts as plugged in
  battery.on = powerMonitor.isOnBatteryPower();
  if (!win || win.isDestroyed()) return;
  try { const b = await win.webContents.executeJavaScript("navigator.getBattery?navigator.getBattery().then(b=>({c:b.charging,l:b.level})):null"); battery.level = b ? b.l : null; } catch (e) { battery.level = null; }
}
function wireCoding() {
  ipcMain.handle('page:coding', (e) => (fromSitePage(e) && coding ? coding.state() : null));
  ipcMain.handle('page:coding:set', (e, x) => (fromSitePage(e) && coding && x ? coding.set({ on: x.on, gentle: x.gentle }) : null));
}
// the owner-only addresses of our data service, asked by this process itself (Node's own client, which does not wait behind the pages)
const ownerDirect = async (method, body, token, where) => { const r = await limitedFetch(PROXY + where, { method, headers: { Authorization: 'Bearer ' + token, ...(body ? { 'Content-Type': 'application/json' } : {}) }, ...(body ? { body: JSON.stringify(body) } : {}) }, 40000, nodeFetchAll || undefined); return { ok: r.ok, status: r.status, doc: await r.json().catch(() => null) }; };
function startCoding(session) {
  const e2e = process.env.JH_E2E === '1'; let asleep = false;
  coding = new Coding({
    dir: path.join(app.getPath('userData'), 'coding-ai'), runtime: codingRuntime(), log, version: app.getVersion(), name: require('node:os').hostname(),
    fetch: (u, o) => net.fetch(u, { ...o, credentials: 'omit' }),
    mail: ((line) => (b) => line.ask('PUT', b))(new OwnerLine({ path: '/owner-api/ai-practice', session, direct: ownerDirect, exec: (js) => { const t = chartPage(); return t ? t.view.webContents.executeJavaScript(js, true) : null; } })),
    prefs: { get: () => ({ on: store.get('codingOn'), gentle: store.get('codingGentle') }), set: (x) => { if ('on' in x) store.set('codingOn', x.on); if ('gentle' in x) store.set('codingGentle', x.gentle); store.flush(); } },
    power: { battery: () => battery, idleSeconds: () => powerMonitor.getSystemIdleTime(), asleep: () => asleep, opening: pageOpening, front: usingApp, giving: () => (assistantOn() || assistant && assistant.model.server && require('node:os').totalmem() < 24 * 1024 ** 3 ? 'assistant' : videos && videos.heavy ? 'video' : ''), own: () => app.getAppMetrics().reduce((n, x) => n + (x.memory ? x.memory.workingSetSize : 0), 0) / 1048576 },
    onChange: (s) => { if (tabs) for (const t of tabs.tabs) if (/\/ai-progress/.test(t.view.webContents.getURL() || '')) t.view.webContents.send('page:coding:at', s); },
  });
  powerMonitor.on('suspend', () => { asleep = true; coding.unload(); }); powerMonitor.on('resume', () => { asleep = false; coding.poke(); });
  powerMonitor.on('on-battery', () => { battery.on = true; readBattery(); }); powerMonitor.on('on-ac', () => { battery.on = false; coding.poke(); });
  // Windows' own "speed limit" falls below 80 on any laptop that works hard, hot or not: only answers that become much slower than usual count as heat (coding.js pace)
  readBattery(); setInterval(readBattery, 60000);
  wireCoding();
  if (!e2e) setTimeout(() => coding.start(), 45000);   // first the app opens in peace
}
// ---------- his personal assistant (assistant/): questions, research and projects, all on this computer; its page is assistant.html ----------
let assistant = null;
const assistantOn = () => !!(assistant && (assistant.job || assistant.projectOn || assistant.model.busy || assistant.model.opening));   // the coding practice makes room meanwhile, and only then: after an answer it goes on; where memory is small, once the assistant's model has left it (six minutes)
function startAssistant(session) {
  const e2e = process.env.JH_E2E === '1', stand = e2e ? process.env.JH_ASSISTANT_STAND_IN || '' : '';
  const pages = () => (tabs ? tabs.tabs.filter((t) => /\/assistant(?:\.html)?(?:[?#]|$)/.test(t.view.webContents.getURL() || '')) : []);
  const notes = new Notes({ ask: ((line) => (m) => line.ask(m))(new OwnerLine({ path: '/brain?videos=1', session, direct: ownerDirect, exec: (js) => { const t = chartPage(); return t ? t.view.webContents.executeJavaScript(js, true) : null; } })) });
  let given = false;
  assistant = new Desk({
    dir: path.join(app.getPath('userData'), 'assistant'), runtime: codingRuntime(), log, notes, fetchDoc, fetchJson, proxy: PROXY, symbols: () => (symbolIndex ? symbolIndex.list : []),
    fetch: (u, o) => net.fetch(u, { ...o, credentials: 'omit' }), catalog: loadCatalog(app.isPackaged ? path.join(process.resourcesPath, 'assistant', 'catalog.json') : path.join(ROOT, '..', 'build', 'assistant', 'catalog.json'), log),
    ...(stand ? JSON.parse(require('node:fs').readFileSync(stand, 'utf8')) : {}),
    power: { battery: () => battery, idleSeconds: () => powerMonitor.getSystemIdleTime() },
    give: (on) => { if (on !== given) { given = on; if (coding) { if (on) coding.unload(); coding.poke(); } } },
    onChange: (x) => {
      for (const t of pages()) t.view.webContents.send('page:assistant:at', x);
      if (x.type === 'project' && !pages().some((t) => tabs && t.id === tabs.activeId)) toast({ title: 'Your report is ready', body: x.title, href: '/assistant.html#project=' + x.id });
    },
  });
  const on = (name, f) => ipcMain.handle('page:assistant:' + name, (e, ...x) => (fromSitePage(e) && assistant ? f(...x) : null)), id = (x) => String(x || '').slice(0, 20);
  on('state', () => assistant.state()); on('ask', (x) => assistant.ask({ q: String((x || {}).q || ''), mode: ['research', 'project'].includes((x || {}).mode) ? x.mode : '', chat: id((x || {}).chat) })); on('stop', () => assistant.stop());
  on('bring', () => assistant.bring()); on('stopBring', () => assistant.model.stopBringing()); on('chat', (i) => assistant.chat(id(i))); on('drop', (i) => assistant.dropChat(id(i)));
  on('thumb', (x) => assistant.thumb({ chat: id((x || {}).chat), n: +(x || {}).n || 0, good: !!(x || {}).good, note: String((x || {}).note || '') })); on('unwish', (t) => assistant.unwish(t)); on('practice', (v) => assistant.setPractice(!!v)); on('test', () => { assistant.test(); return true; });
  on('project', (i) => assistant.getProject(id(i))); on('projectDo', (i, what) => { ({ stop: () => assistant.stopProject(id(i)), go: () => assistant.goProject(id(i)), drop: () => assistant.dropProject(id(i)) }[what] || (() => {}))(); return true; });
  if (!e2e) assistant.start();
}
// The model's program is started from a copy in the app's data folder, so an update of the app never finds its files in use.
function codingRuntime() {
  const fs = require('node:fs'), from = app.isPackaged ? path.join(process.resourcesPath, 'coding') : path.join(ROOT, '..', 'build', 'coding'), to = path.join(app.getPath('userData'), 'coding-ai', 'program');
  try {
    const stamp = fs.readFileSync(path.join(from, 'from.txt'), 'utf8'); let had = ''; try { had = fs.readFileSync(path.join(to, 'from.txt'), 'utf8'); } catch (e) { /* first time */ }
    if (had !== stamp) { fs.rmSync(to, { recursive: true, force: true }); fs.mkdirSync(to, { recursive: true }); for (const f of fs.readdirSync(from).sort((a, b) => (a === 'from.txt') - (b === 'from.txt'))) fs.copyFileSync(path.join(from, f), path.join(to, f)); }
  } catch (e) { log(`coding program: ${e.message}`); }
  return to;
}
function codingMenu() {
  const s = coding ? coding.state() : {};
  return [
    { label: 'Practice on this computer', type: 'checkbox', checked: !!s.on, enabled: !!coding, click: (mi) => coding.set({ on: mi.checked }) },
    { label: 'Gentle: only when this computer has time', type: 'checkbox', checked: !!s.gentle, enabled: !!coding, click: (mi) => coding.set({ gentle: mi.checked }) },
    { type: 'separator' }, { label: 'What it learned', click: () => openItem({ type: 'page', href: '/ai-progress.html#c-home' }, { newTab: true }) },
  ];
}

function handleDeepLink(link) {
  const d = parseDeepLink(link);
  if (!d) return;
  if (!tabs) { pendingLink = link; return; }
  if (d.type === 'youtube') { if (youtube) youtube.came(d); } else if (d.type === 'desk') openItem({ type: 'desk', key: d.key });
  else if (d.type === 'chart') tabs.openChart(d.symbol);
  else openItem({ type: 'url', url: d.url });
  if (win) { if (win.isMinimized()) win.restore(); win.focus(); }
}

app.on('second-instance', (e, argv) => {
  const link = argv.find(a => String(a).startsWith('justhodl://'));
  if (link) handleDeepLink(link);
  else if (win) { if (win.isMinimized()) win.restore(); win.focus(); }
});
app.on('open-url', (e, url) => { e.preventDefault(); handleDeepLink(url); });

// ---------- this computer, allowed once on his phone (link.js) ----------
let link = null, linkWin = null;
function showLink() {
  if (!win) return;
  if (linkWin && !linkWin.isDestroyed()) { linkWin.focus(); return; }
  linkWin = new BrowserWindow({
    parent: win, width: 460, height: 300, resizable: false, minimizable: false, maximizable: false, fullscreenable: false, frame: false, show: false,
    title: 'Allow this computer', backgroundColor: '#0b0d11',
    webPreferences: { preload: PRELOAD_LINK, contextIsolation: true, nodeIntegration: false, sandbox: true },
  });
  linkWin.webContents.setWindowOpenHandler(() => ({ action: 'deny' }));
  linkWin.webContents.on('will-navigate', (e) => e.preventDefault());
  linkWin.once('ready-to-show', () => { if (linkWin) linkWin.show(); });
  linkWin.on('closed', () => { linkWin = null; if (link) link.closed(); });
  linkWin.loadFile(path.join(RENDERER, 'link.html'));
}
function closeLink() { if (linkWin && !linkWin.isDestroyed()) linkWin.close(); }
function tellLink(s) {
  if (s.linked === true) {
    if (linkWin && !linkWin.isDestroyed()) { linkWin.webContents.send('link:state', { linked: true }); setTimeout(closeLink, 5000); }
    return;
  }
  if (linkWin && !linkWin.isDestroyed()) linkWin.webContents.send('link:state', { number: s.number || '', refused: !!s.refused });
}
// The pages get the sign-in where the site keeps one; a page that was drawn without it is drawn again.
async function giveSession(session) {
  const code = putSession(SESSION_KEY, session);
  for (const t of tabs ? tabs.tabs : []) {
    if (t.x || classify(t.view.webContents.getURL()) !== 'app') continue;
    try { const put = await t.view.webContents.executeJavaScript(code); if (put || !t.signedIn) { t.signedIn = true; t.view.webContents.reload(); } } catch (e) { log(`session ${e && e.message}`); }
  }
}
function startLink() {
  link = new Link({
    post: (p, b) => door.post(p, b), name: require('node:os').hostname(), show: showLink, state: tellLink, session: giveSession, log,
    linked: () => toast({ title: 'Connected', body: 'This computer is allowed. JustHodl opens here without a sign-in from now on.' }),
  });
  const fromLink = (e) => !!linkWin && !linkWin.isDestroyed() && e.sender === linkWin.webContents;
  let codeId = '';
  ipcMain.on('link:ready', (e) => { if (fromLink(e)) tellLink(link.is); });
  ipcMain.on('link:close', (e) => { if (fromLink(e)) closeLink(); });
  ipcMain.handle('link:sendCode', async (e) => {
    if (!fromLink(e)) return null;
    const r = await door.post('/_door/code/send', {}).catch(() => null);
    codeId = (r && r.body.id) || '';
    return { ok: !!codeId, status: r && r.status };
  });
  ipcMain.handle('link:useCode', async (e, code) => {
    if (!fromLink(e) || !codeId) return null;
    const r = await door.post('/_door/code/check', { id: codeId, code: String(code).toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 8) }).catch(() => null);
    const ok = !!r && r.status === 200;
    if (ok) await link.look();
    return { ok };
  });
  link.start();
}

// Allowed, or signed in: read everything again and open the other tabs that were showing the closed page.
function afterSignIn() {
  for (const x of [catalog, smartBoards, sectorBoard, marketPulse, symbolIndex, dayMovers]) { try { if (x) Promise.resolve(x.refresh()).catch(() => {}); } catch (e) { /* its own timer reads again */ } }
  if (watcher) for (const m of ['refreshTape', 'refreshWatch', 'refreshAlarms', 'refreshLeverage', 'refreshSpx', 'refreshMomentum', 'refreshCalendar', 'refreshFeeds']) Promise.resolve(watcher[m]()).catch(() => {});
  if (tabQuotes) tabQuotes.check().catch(() => {});
  for (const t of tabs ? tabs.tabs : []) {
    if (t.x) continue;
    const wc = t.view.webContents;
    wc.executeJavaScript('!!document.querySelector("script[src^=\\"/_door/door.js\\"],meta[name=jh-closed]")').then((shut) => { if (shut) wc.reload(); }).catch(() => {});
  }
}

app.whenReady().then(async () => {
  nativeTheme.themeSource = 'dark';
  app.userAgentFallback = cleanUserAgent(app.userAgentFallback);
  store = new Store(app.getPath('userData'));
  store.data.workspaces = WS.valid(store.get('workspaces'), classify);
  const ses = session.fromPartition('persist:justhodl');
  ses.setUserAgent(cleanUserAgent(ses.getUserAgent()));
  ses.setPermissionRequestHandler((wc, permission, cb, details) => {
    const ok = classify(details.requestingUrl || wc.getURL()) === 'app' && ['notifications', 'clipboard-sanitized-write', 'clipboard-read', 'fullscreen'].includes(permission);
    cb(ok);
  });

  // X's own session: signed in there once, it stays signed in. It may copy and go full screen, nothing else.
  const xSes = session.fromPartition('persist:x');
  xSes.setUserAgent(cleanUserAgent(xSes.getUserAgent()));
  xSes.setPermissionRequestHandler((wc, permission, cb, details) => cb(classify(details.requestingUrl || wc.getURL()) === 'x' && ['clipboard-sanitized-write', 'fullscreen'].includes(permission)));
  // Tests only: every address asked for in X's session is answered here, so a test run never reaches X and can post nothing.
  if (process.env.JH_E2E === '1') xSes.protocol.handle('https', (rq) => new Response(`<!doctype html><title>X stand-in</title><body style="background:#000;color:#fff;font:16px sans-serif"><p>${new URL(rq.url).hostname}</p></body>`, { headers: { 'content-type': 'text/html' } }));

  const appKey = process.env.JH_E2E === '1' && process.env.JH_DOOR_APP ? process.env.JH_DOOR_APP : deviceKey(path.join(app.getPath('userData'), 'app-key'), safeStorage, log);
  door = new Door({ ses, site: SITE, proxy: PROXY, bucket: S3_ROOT, app: appKey, log, onSignIn: afterSignIn });
  // Tests only: the owner's cookie for a run, made by the build from the service secret.
  if (process.env.JH_E2E === '1' && process.env.JH_DOOR_COOKIE) {
    await ses.cookies.set({ url: SITE, name: DOOR_COOKIE, value: process.env.JH_DOOR_COOKIE, path: '/', secure: true, httpOnly: true, sameSite: 'lax', expirationDate: Date.now() / 1000 + 7200 }).catch((e) => log(`door cookie ${e && e.message}`));
  }
  // A new version starts without the pages' kept copies: an old one of the site's sign-in script opened Google's page (2026-12-25).
  if (store.get('cleanFor') !== app.getVersion()) {
    await ses.clearStorageData({ storages: ['serviceworkers', 'cachestorage'] }).catch((e) => log(`kept copies ${e && e.message}`));
    store.set('cleanFor', app.getVersion());
  }
  await door.start().catch((e) => log(`door ${e && e.message}`));

  catalog = new Catalog({
    cacheDir: app.getPath('userData'), bundledFile: BUNDLED_INDEX, log,
    fetchImpl: (url, init) => limitedFetch(url, init, 60000),
    onChange: (ix, source) => { log(`menu index ${source} ${ix.generated_at}`); send('index', { index: ix, source }); },
  });
  catalog.loadLocal();

  createWindow();
  startTabs(ses, xSes);
  wireIpc();
  videos = new Videos({
    BrowserWindow, session, net, log, userAgent: cleanUserAgent(ses.getUserAgent()),
    libDir: app.isPackaged ? path.join(process.resourcesPath, 'listen') : path.join(ROOT, '..', 'build', 'listen'),
    modelDir: path.join(app.getPath('userData'), 'speech-model'),
    // his assistant's answer comes first, a low battery is left alone (a video he asked for himself goes on), a saved video is only
    // compared with its sound while nobody uses the computer (2027-01-01: "My system is very slow"), and the coding practice makes room
    room: (ear) => (assistantOn() ? 'assistant' : ear && battery.on && battery.level !== null && battery.level < .4 ? 'battery' : ear && powerMonitor.getSystemIdleTime() < 600 ? 'here' : ''),
    onHeavy: (on) => { if (coding) { if (on) coding.unload(); coding.poke(); } },
    memoryOf: (w) => { try { const p = w.webContents.getOSProcessId(), m = app.getAppMetrics().find((x) => x.pid === p); return m && m.memory ? m.memory.peakWorkingSetSize || m.memory.workingSetSize : 0; } catch (e) { return 0; } },
    // Tests only: a page made by the test answers for YouTube, so a test run never reaches it.
    standIn: process.env.JH_E2E === '1' ? process.env.JH_VIDEO_STAND_IN || path.join(app.getPath('userData'), 'no-videos') : null, realWriter: process.env.JH_E2E === '1' && process.env.JH_VIDEO_WRITER === 'real',
  });
  const doorSession = async () => { const r = await door.post('/_door/link/open', { name: require('node:os').hostname(), session: true }); return (r && r.body && r.body.linked === true && r.body.session) || null; };
  videoQueue = new VideoQueue({
    videos, log, version: app.getVersion(), freeGb: () => require('node:os').freemem() / 1073741824, away: () => powerMonitor.getSystemIdleTime() > 600,
    diskGb: () => { try { const d = require('node:fs').statfsSync(app.getPath('userData')); return d.bavail * d.bsize / 1073741824; } catch (e) { return 99; } },
    exec: (js) => { const t = chartPage(); return t ? t.view.webContents.executeJavaScript(js, true) : null; },
    // when no page answers: through the door, by Node's own client, which does not wait behind the pages
    direct: async (method, body, token, query) => { const r = await limitedFetch(PROXY + '/owner-api/brain-videos' + query, { method, headers: { Authorization: 'Bearer ' + token, ...(body ? { 'Content-Type': 'application/json' } : {}) }, ...(body ? { body: JSON.stringify(body) } : {}) }, 40000, nodeFetchAll || undefined); return { ok: r.ok, status: r.status, doc: await r.json().catch(() => null) }; },
    // the chart holds no sign-in, or an old one: this allowed computer gets one from the door, for this list alone
    session: doorSession,
    // only while a list is at work, the charger is in and he said so on the Brain page; a shut lid sleeps all the same
    awake: keepAwake,
  });
  powerMonitor.on('resume', () => setTimeout(() => videoQueue.look(), 15000)); powerMonitor.on('on-battery', () => keepAwake(false)); powerMonitor.on('on-ac', () => videoQueue.look());
  youtube = new YouTube({ fetch: (u, o) => net.fetch(u, { ...o, credentials: 'omit' }), call: (m, b) => videoQueue.call(m, b), open: (u) => shell.openExternal(u), log });
  wireVideos();
  if (process.env.JH_E2E !== '1') videoQueue.start();
  startCoding(doorSession);
  startAssistant(doorSession);
  if (process.env.JH_E2E !== '1' || process.env.JH_E2E_LINK === '1') startLink();
  catalog.start();
  updater = startUpdater({
    log, onStatus: (s) => { updateStatus = { ...updateStatus, ...s }; send('update', updateStatus); },
    isMinimized: () => !win || win.isMinimized() || !win.isVisible(),
    isBusy: () => !!videos && videos.state().some(v => !v.over),   // not in the middle of a video
    beforeInstall: () => {
      const c = tabs && tabs.chart;
      if (c) store.set('resumeChart', c.view.webContents.getURL() || c.url);
      if (tabs) {
        store.set('tabs', tabs.tabs.filter(t => !t.pinned && !t.failed).map(t => t.url));
        store.set('activeTab', Math.max(0, tabs.tabs.findIndex(t => t.id === tabs.activeId)));
      }
      store.flush();
    },
  });
  siteUpdates = new SiteUpdates({
    fetch: (u, o) => limitedFetch(u, o, 30000), url: SITE_MANIFEST_URL, origin: new URL(SITE).origin,
    intervalMs: SITE_CHECK_MS, idleS: SITE_IDLE_S, log,
    tabs: () => (tabs ? tabs.tabs.map(t => ({ id: t.id, url: (!t.asleep && t.view.webContents.getURL()) || t.url, visible: t.id === tabs.activeId })) : []),
    reload: (id) => { const t = tabs && tabs.get(id); if (!t || t.asleep) return; if (t.failed || t.crashed) { t.failed = t.crashed = false; t.view.webContents.loadURL(t.url).catch(() => {}); } else t.view.webContents.reloadIgnoringCache(); },
    idleSeconds: () => powerMonitor.getSystemIdleTime(),
    windowAway: () => !win || win.isMinimized() || !win.isVisible(),
  });
  siteUpdates.start();
  // Coming back to the window: look for app and site updates (not more than once a minute).
  let lastFocusLook = 0;
  win.on('focus', () => {
    const now = Date.now();
    if (now - lastFocusLook < 60 * 1000) return;
    lastFocusLook = now;
    if (updater) updater.nudge();
    if (siteUpdates) siteUpdates.check();
  });
  watcher = new Watcher({ fetchDoc, store, notify: toast, log, onWatch: (w) => { send('watch', w); if (symbolBrief) symbolBrief.rebuild(); }, onTape: (t) => send('tape', t) });
  watcher.start();
  priceAlerts = new PriceAlerts({ store, fetchJson, proxy: PROXY, readChart: readChartAlerts, writeChart: writeChartAlerts, liveSymbols: chartSymbols, notify: (n) => toast({ ...n, chart: n.href && /^\/chart\.html#s=/.test(n.href) ? decodeURIComponent(n.href.split('#s=')[1]) : '' }), log, onChange: (st) => send('alerts', st) });
  priceAlerts.start();
  tabQuotes = new TabQuotes({ fetchJson, proxy: PROXY, symbols: tabSymbols, onChange: () => { if (tabs) send('tabs', withQuotes(tabs.state())); } });
  tabQuotes.start();
  symbolBrief = new SymbolBrief({ fetchDoc, calendar: () => watcher && watcher.calendar, log, onChange: (b) => send('brief', b) });
  stockRead = new StockRead({ fetchDoc, fetchJson, proxy: PROXY, log, onChange: (x) => send('stockread', x) });
  followChartSymbol();
  smartBoards = new SmartBoards({ fetchDoc, store, notify: toast, log, onChange: (b) => send('boards', b),
    symbols: () => chartSymbols().concat(priceAlerts ? priceAlerts.list().map(a => a.sym) : []) });
  smartBoards.start();
  sectorBoard = new SectorBoard({ fetchDoc, log, onChange: (x) => send('sectors', x) });
  sectorBoard.start();
  // each tool's test verdict (proven, cuts risk, no edge, not tested) for the tools category panels; the document changes once a day
  const readVerdicts = () => fetchDoc('data/tool-verdicts.json').then((d) => { if (d && d.links) { toolVerdicts = d; send('toolverdicts', d); } }).catch(() => {});
  setTimeout(readVerdicts, 4000);
  setInterval(readVerdicts, 6 * 3600 * 1000);
  marketPulse = new MarketPulse({ fetchJson, fetchDoc, proxy: PROXY, log, onChange: (x) => send('markets', x) });
  marketPulse.start();
  // Each file read gives up after 12 s, so one stuck request can't leave the search box on "Searching..." for good;
  // the lookup code then tries the data proxy.
  // The time limit covers the whole file, not only its first bytes: a download that stalls part way used to leave the
  // search waiting for minutes, because the search code shares one download per file among every lookup (2026-12-17).
  // The search reads through a session of its own (its own connections and cache), so it never waits behind the
  // app's other reads of the same data bucket (2026-12-18).
  // The series search reads through its own connections. A read that stalls can keep its connection after the time
  // limit, and the Windows test of 2026-12-18 23:25 UTC then saw every later search wait for six minutes. So a stalled
  // read drops all of the search's connections, and a second stall in a row moves the search to fresh ones.
  // Fresh connections were not enough in the Windows test of 2026-12-19 07:28 UTC: Chromium's network service kept
  // stalling the search's reads for minutes. After a second stall in a row the search reads through Node's own HTTP
  // client for 10 minutes, which does not go through Chromium at all, then goes back.
  let searchSes = session.fromPartition('jh-series-search'), searchGen = 0, searchStalls = 0, searchNodeUntil = 0;
  const nodeFetch = typeof globalThis.fetch === 'function' ? globalThis.fetch.bind(globalThis) : null;
  const searchFetch = (u, o) => {
    if (nodeFetch && Date.now() < searchNodeUntil) { const { cache, ...rest } = o || {}; return nodeFetch(u, rest); }
    return typeof searchSes.fetch === 'function' ? searchSes.fetch(u, o) : net.fetch(u, o);
  };
  const searchRead = async (url, opts) => {
    try { const r = await limitedFetch(url, opts, 20000, searchFetch); searchStalls = 0; return r; } catch (e) {
      if (e && (e.name === 'AbortError' || /abort/i.test(String(e.message)))) {
        searchStalls++;
        log(`library read stalled (${searchStalls} in a row): dropping its connections`);
        try { if (typeof searchSes.closeAllConnections === 'function') searchSes.closeAllConnections().catch(() => {}); } catch (_) { /* best effort */ }
        if (searchStalls >= 2) {
          searchGen++; searchStalls = 0; searchSes = session.fromPartition('jh-series-search-' + searchGen);
          if (nodeFetch && Date.now() >= searchNodeUntil) { searchNodeUntil = Date.now() + 10 * 60 * 1000; log('library reads go through Node for 10 minutes'); }
        }
      }
      throw e;
    }
  };
  seriesLibrary = new SeriesLibrary({ files: LIBRARY_FILES, fetch: searchRead, log });
  symbolIndex = new SymbolIndex({ fetchDoc, log });
  symbolIndex.start();
  dayMovers = new DayMovers({ fetchJson, proxy: PROXY, symbols: () => symbolIndex.list, log, onChange: (x) => send('movers', x) });
  dayMovers.start();

  const link = pendingLink || process.argv.find(a => String(a).startsWith('justhodl://'));
  if (link) handleDeepLink(link);

  if (process.env.JH_E2E === '1') {
    global.jhTest = {
      tabs: () => tabs.state(),
      video: (id, opt) => videos.read(id, opt || {}),
      videos: () => videos.state(),
      coding: () => coding.state(),
      codingSet: (x) => coding.set(x),
      codingMenu: () => codingMenu().map((m) => [m.label, m.checked]),
      tabUrl: (id) => { const t = tabs.get(id); return t && (t.asleep ? t.url : t.view.webContents.getURL()); },
      restTab: (id) => tabs.rest(id, 'test'),
      tabMemory: async (id) => { const t = tabs.get(id); if (!t) return null; const pid = t.view.webContents.getOSProcessId(); const m = app.getAppMetrics().find(x => x.pid === pid); return m ? Math.round(m.memory.workingSetSize / 1024) : null; },
      closeTab: (id) => tabs.close(id),
      xTabs: () => tabs.tabs.filter(t => t.x).map(t => ({ id: t.id, url: t.view.webContents.getURL(), apart: t.view.webContents.session === xSes && xSes !== ses })),
      focusTab: (id) => { const t = tabs.get(id); if (!t) return false; win.show(); win.focus(); tabs.activate(id); t.view.webContents.focus(); return true; },
      execInTab: (id, js) => { const t = tabs.get(id); return t ? t.view.webContents.executeJavaScript(js, true) : null; },
      // Runs at once in the page's current document, even while it is still loading (executeJavaScript waits for the load to end).
      frameExec: (id, js) => { const t = tabs.get(id); const f = t && t.view.webContents.mainFrame; return f ? f.executeJavaScript(js, true) : null; },
      // 2026-12-17: real mouse input inside a tab (drawing tools check: place, drag, undo with the app's own pointer)
      mouseInTab: async (id, steps) => {
        const t = tabs.get(id); if (!t) return false;
        const wc = t.view.webContents;
        for (const s of steps || []) {
          if (s.wait) { await new Promise(r => setTimeout(r, s.wait)); continue; }
          if (s.key) { wc.sendInputEvent({ type: 'keyDown', keyCode: s.key, modifiers: s.mods || [] }); wc.sendInputEvent({ type: 'keyUp', keyCode: s.key, modifiers: s.mods || [] }); continue; }
          wc.sendInputEvent({ type: s.type, x: Math.round(s.x), y: Math.round(s.y), button: 'left', clickCount: s.type === 'mouseMove' ? 0 : 1, movementX: 0, movementY: 0 });
          await new Promise(r => setTimeout(r, s.type === 'mouseMove' ? 16 : 40));
        }
        return true;
      },
      capture: async (id) => { const t = tabs.get(id); if (!t) return null; const img = await t.view.webContents.capturePage(); return img.toPNG().toString('base64'); },
      captureWindow: async () => {
        // The whole window as the user sees it (frame, menu, the page and the search box on top), built from the app's own
        // layers: the window's frame and menu, then each visible view in its place, in stacking order. A screen grab of the
        // window (desktopCapturer) stopped the build PC's app from drawing for up to a minute after each picture.
        const base = await win.webContents.capturePage();
        const size = base.getSize();
        const [cw] = win.getContentSize();
        const k = cw ? size.width / cw : 1;
        const layers = [];
        for (const v of win.contentView.children) {
          try {
            if (!v.webContents || (typeof v.getVisible === 'function' && !v.getVisible())) continue;
            const b = v.getBounds();
            if (!b.width || !b.height) continue;
            const img = await v.webContents.capturePage();
            if (img.isEmpty()) continue;
            layers.push({ x: Math.round(b.x * k), y: Math.round(b.y * k), w: Math.round(b.width * k), h: Math.round(b.height * k), png: img.toPNG().toString('base64') });
          } catch (e) { /* a view that can't be drawn is left out */ }
        }
        if (!layers.length) return base.toPNG().toString('base64');
        const js = `(async (base, layers, W, H) => {
          const bmp = (b64) => { const s = atob(b64); const a = new Uint8Array(s.length); for (let i = 0; i < s.length; i++) a[i] = s.charCodeAt(i); return createImageBitmap(new Blob([a], { type: 'image/png' })); };
          const c = document.createElement('canvas'); c.width = W; c.height = H; const g = c.getContext('2d');
          g.drawImage(await bmp(base), 0, 0, W, H);
          for (const l of layers) g.drawImage(await bmp(l.png), l.x, l.y, l.w, l.h);
          return c.toDataURL('image/png').split(',')[1];
        })(${JSON.stringify(base.toPNG().toString('base64'))}, ${JSON.stringify(layers)}, ${size.width}, ${size.height})`;
        try { return await win.webContents.executeJavaScript(js, true); } catch (e) { return base.toPNG().toString('base64'); }
      },
      capturePalette: async () => { if (!palette) return null; const img = await palette.webContents.capturePage(); return img.toPNG().toString('base64'); },
      paletteOpen: () => paletteOpen,
      update: () => ({ ...updateStatus, version: app.getVersion() }),
      installUpdate: () => updater.install(),
      siteUpdates: () => siteUpdates.state(),
      siteCheck: () => siteUpdates.check(),
      // Pretends the deploy before this one had other hashes for these pages, then takes the live file list again:
      // the open tabs showing them count as changed and reload by the app's own rules.
      siteChangedFrom: (paths) => {
        const files = { ...siteUpdates.files };
        for (const p of paths) files[p] = 'older-' + (files[p] || 'none');
        const live = { commit_sha: siteUpdates.commit, files_sha256: siteUpdates.files };
        siteUpdates.files = files; siteUpdates.commit = 'older';
        const n = siteUpdates.take(live); siteUpdates.apply(); return { marked: n, state: siteUpdates.state() };
      },
      openItem: (item, opts) => openItem(item, opts),
      index: () => ({ source: catalog.source, generated_at: catalog.index && catalog.index.generated_at, counts: catalog.index && catalog.index.counts }),
      userAgent: () => ses.getUserAgent(),
      pageBounds: () => pageBounds(),
      newChartTab: (sym) => newChartTab(sym),
      chartLayout: (n) => chartLayout(n),
      chartStudy: (id, on) => chartStudy(id, on),
      snapshot: () => snapshot(),
      prefs: () => prefs(),
      watch: () => watcher.state(),
      tape: () => watcher.tape,
      toasts: () => shownToasts.slice(),
      // Pretends the last look saw other bands, then looks again: the real readings now count as changes.
      watchAgainFrom: async (states) => { store.set('watchState', states); await watcher.refreshWatch(); return watcher.state(); },
      saveWorkspace: (n) => saveWorkspace(n),
      openWorkspace: (n) => openWorkspace(n),
      removeWorkspace: (n) => removeWorkspace(n),
      priceAlerts: () => priceAlerts.state(),
      addPriceAlert: (a) => priceAlerts.add(a),
      removePriceAlert: (id) => priceAlerts.remove(id),
      checkPriceAlerts: () => priceAlerts.check(),
      chartAlerts: () => readChartAlerts(),
      brief: () => symbolBrief.state(),
      briefFor: () => briefFor,
      showBrief: (sym) => { stockRead.show(sym).catch(() => {}); return symbolBrief.show(sym); },
      stockRead: () => stockRead.state(),
      showStockRead: (sym) => stockRead.show(sym),
      boards: () => smartBoards.state(),
      refreshBoards: () => smartBoards.refresh(),
      sectors: () => sectorBoard.state(),
      refreshSectors: () => sectorBoard.refresh(),
      markets: () => marketPulse.state(),
      refreshMarkets: () => marketPulse.refresh(),
      symbols: () => symbolIndex.state(),
      libraryInfo: () => seriesLibrary.info(),
      librarySearch: (q, o) => seriesLibrary.search(q, o || {}),
      movers: () => dayMovers && dayMovers.state(),
      openPalette: (q) => openPalette('all', q || ''),
      paletteRows: () => palette && palette.webContents.executeJavaScript('[...document.querySelectorAll(".row")].slice(0, 12).map(r => ({ t: r.querySelector(".t").textContent, s: (r.querySelector(".s") || {}).textContent || "", k: r.querySelector(".badge").textContent }))'),
      choosePalette: (i) => palette && palette.webContents.executeJavaScript(`document.querySelector('.row[data-i="${i}"]').click()`),
    };
  }
});

app.on('window-all-closed', () => { if (process.platform !== 'darwin') app.quit(); });
app.on('before-quit', () => { if (coding) coding.dispose(); if (assistant) assistant.dispose(); if (videoQueue) videoQueue.stop(); if (videos) videos.dispose(); if (store) store.flush(); if (catalog) catalog.stop(); if (watcher) watcher.stop(); if (priceAlerts) priceAlerts.stop(); if (smartBoards) smartBoards.stop(); if (sectorBoard) sectorBoard.stop(); if (marketPulse) marketPulse.stop(); if (symbolIndex) symbolIndex.stop(); if (dayMovers) dayMovers.stop(); if (tabQuotes) tabQuotes.stop(); if (siteUpdates) siteUpdates.stop(); });
