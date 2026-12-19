// Khalid 2026-12-16: "change the Bloomberg Go name to just GO" and "the Go engine should always open full screen and have the
// mark to close it". GO's page fills the window above the site's bars with one X; the chart opens GO in a window that covers
// the whole page; inside the desktop app the page asks the app for the whole window while GO is open.
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const R = path.resolve(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');

test('GO page: named GO, fills the window, one X that closes it, Esc closes it', () => {
  const page = read('bb-go.html');
  assert.match(page, /<title>GO · every engine by command · JustHodl<\/title>/);
  assert.match(page, /<h1>GO<\/h1>/);
  assert.doesNotMatch(page, /Bloomberg <GO>|Bloomberg yellow-key/);
  assert.match(page, /<button type="button" id="go-x" aria-label="Close GO"/);
  assert.match(page, /\.gofs\{position:fixed;inset:0;z-index:2147480000;overflow:auto/);
  assert.match(page, /#go-x\{position:fixed;top:10px;right:14px;z-index:2147480001/);
  assert.ok(page.indexOf('<div class="gofs" id="gofs">') < page.indexOf('<div class="wrap">'), 'the board sits inside the full-screen layer');
  assert.match(page, /function closeGo\(\)/);
  assert.match(page, /parent\.document\.getElementById\("wsx"\)/, 'inside the chart window the X closes that window');
  assert.match(page, /history\.back\(\); else location\.href = "\/";/);
  assert.match(page, /if \(e\.key === "Escape" && this\.value\) \{ this\.value = ""; filter\(\); e\.stopPropagation\(\); \}/, 'Esc clears the box first');
});

test('chart: GO opens over the whole page with a large X; any other desk takes the normal window back', () => {
  const js = read('jh-chart-bbgo.js');
  assert.match(js, /if \(kind === "go"\) return openGoFull\(\);/);
  assert.match(js, /ov\.setAttribute\("data-full", "go"\)/);
  assert.match(js, /#ws-overlay\.on\[data-full=go\]\{padding:0!important/);
  assert.match(js, /aria-label='Close GO'/);
  assert.match(js, /jhDesktop\.fullView\(!!on\)/);
  assert.match(js, /clearFull\(\);\n\s+var r = REROUTE\[kind\];/);
  // the app's Close desk key looks for className 'on', so GO keeps exactly that class
  assert.match(js, /ov\.className = "on";\n\s+ov\.setAttribute\("data-full", "go"\)/);
});

test('chart: GO window opens and closes in a small DOM', () => {
  const vm = require('vm');
  const els = {};
  const listeners = [];
  const mk = (id) => ({ id, className: '', attrs: {}, innerHTML: '', setAttribute(k, v) { this.attrs[k] = v; }, getAttribute(k) { return k in this.attrs ? this.attrs[k] : null; }, removeAttribute(k) { delete this.attrs[k]; } });
  els['ws-overlay'] = mk('ws-overlay');
  let full = [];
  const doc = {
    readyState: 'complete',
    head: { appendChild(n) { els[n.id] = n; } },
    documentElement: { appendChild() {} },
    createElement: () => mk(''),
    getElementById(id) {
      if (id === 'wsx') { if (!els.wsx && els['ws-overlay'].innerHTML.includes('id=wsx')) els.wsx = mk('wsx'); return els['ws-overlay'].innerHTML.includes('id=wsx') ? els.wsx : null; }
      return els[id] || null;
    },
    addEventListener(t, f) { listeners.push([t, f]); },
    removeEventListener(t, f) { const i = listeners.findIndex(x => x[1] === f); if (i >= 0) listeners.splice(i, 1); },
    querySelector: () => null, querySelectorAll: () => [],
  };
  const opened = [];
  const win = { document: doc, location: { href: '/chart.html', search: '' }, localStorage: { getItem: () => null, setItem() {} },
    jhDesktop: { fullView: (on) => full.push(on) }, jhOpenWorkspace(k) { opened.push(k); }, setTimeout, clearTimeout, setInterval: () => 0, clearInterval() {},
    URLSearchParams, console };
  win.window = win; win.top = win; win.self = win;
  vm.createContext(win);
  vm.runInContext(read('jh-chart-bbgo.js'), win);
  win.jhOpenWorkspace('go');
  const ov = els['ws-overlay'];
  assert.equal(ov.className, 'on');
  assert.equal(ov.getAttribute('data-full'), 'go');
  assert.match(ov.innerHTML, /<span>GO<\/span>/);
  assert.match(ov.innerHTML, /src='\/bb-go\.html'/);
  assert.deepEqual(full, [true]);
  const esc = listeners.filter(x => x[0] === 'keydown').pop();
  assert.ok(esc, 'Esc closes GO');
  esc[1]({ key: 'Escape', preventDefault() {} });
  assert.equal(ov.className, '');
  assert.equal(ov.getAttribute('data-full'), null);
  assert.deepEqual(full, [true, false]);
  win.jhOpenWorkspace('repo');
  assert.deepEqual(opened, ['repo'], 'other desks still open as before');
  win.jhOpenWorkspace('go');
  els.wsx.onclick();
  assert.equal(ov.className, '');
  assert.deepEqual(full, [true, false, true, false]);
});

test('desktop app: GO named GO; the page that opened GO gets the whole window until it closes', () => {
  const shell = read('desktop/src/renderer/shell.js');
  assert.match(shell, /title="\$\{esc\('GO · every engine by command' \+ DRAG_TIP\)\}"><b class="go-k">GO<\/b><span>Every engine by command<\/span>/);
  assert.doesNotMatch(shell, /Bloomberg GO/);
  const pre = read('desktop/src/preload/page.js');
  assert.match(pre, /fullView: \(on\) => ipcRenderer\.send\('page:full', !!on\)/);
  const main = read('desktop/src/main/main.js');
  assert.match(main, /ipcMain\.on\('page:full', \(e, on\) => \{\n\s+if \(!fromSitePage\(e\)\) return;/);
  assert.match(main, /a\.view\.webContents === fullViewWc\) return \{ x: 0, y: 0, width: w, height: h \}/);
  assert.match(main, /wc\.once\('did-navigate', off\)/);
});

test('GO is named GO in the side bar, the chart search and the app menu', () => {
  const drawer = read('jh-nav-drawer.js');
  assert.match(drawer, /'<b>GO<\/b><span>Every engine by command<\/span><\/a>'/);
  assert.doesNotMatch(drawer, /Bloomberg GO/);
  const engine = read('jh-chart-engine.js');
  assert.match(engine, /"GO · "\+f\.g\);/);
  assert.doesNotMatch(engine, /Bloomberg <GO>/);
  const ix = read('desktop/scripts/build-index.mjs');
  assert.match(ix, /DESK_RENAME = \{ go: \{ title: 'GO', subtitle: 'every engine by command' \} \}/);
  const nav = JSON.parse(read('nav-manifest.json'));
  const all = nav.categories.flatMap(c => c.pages);
  assert.equal(all.find(p => p.href === '/bb-go.html').title, 'GO · every engine by command');
});

// Tools like GO (Khalid 2026-12-16: "think of other features like go that would make my system versatile and easy to use")
function loadKeys(opts) {
  const vm = require('vm');
  const store = {};
  const listeners = [];
  const appended = [];
  const els = opts.overlay ? { 'ws-overlay': {} } : {};
  const doc = {
    readyState: 'loading', title: opts.title || 'Liquidity · Fed and Treasury net liquidity · JustHodl',
    head: { appendChild(n) { appended.push(n); } }, documentElement: { appendChild(n) { appended.push(n); } },
    body: { appendChild(n) { appended.push(n); els[n.id] = n; } },
    createElement: () => ({ id: '', style: {}, addEventListener() {}, querySelector: () => null, remove() { delete els[this.id]; } }),
    getElementById: (id) => els[id] || null,
    addEventListener(t, f) { listeners.push([t, f]); },
  };
  const opened = [];
  const win = {
    document: doc, location: { pathname: opts.path || '/liquidity.html', href: opts.path || '/liquidity.html' },
    localStorage: { getItem: k => (k in store ? store[k] : null), setItem: (k, v) => { store[k] = String(v); } },
    addEventListener(t, f) { if (t === 'load') win.__load = f; }, setTimeout: (f) => f(),
  };
  if (opts.overlay) win.jhOpenWorkspace = (k) => opened.push(k);
  win.window = win; win.top = win; win.parent = win;
  vm.createContext(win);
  vm.runInContext(read('jh-go-keys.js'), win);
  return { win, doc, store, listeners, opened, appended, els };
}

test('GO keys: Ctrl+G opens GO on the chart, anywhere else it goes to the GO page', () => {
  const c = loadKeys({ overlay: true, path: '/chart.html' });
  const key = c.listeners.find(x => x[0] === 'keydown')[1];
  let prevented = 0;
  key({ key: 'g', ctrlKey: true, preventDefault() { prevented++; }, stopPropagation() {} });
  assert.deepEqual(c.opened, ['go']);
  assert.equal(prevented, 1);
  const p = loadKeys({ overlay: false, path: '/repo.html' });
  p.listeners.find(x => x[0] === 'keydown')[1]({ key: 'G', metaKey: true, preventDefault() {}, stopPropagation() {} });
  assert.equal(p.win.location.href, '/bb-go.html');
});

test('GO keys: "?" opens one sheet of every shortcut, not while typing', () => {
  const c = loadKeys({ overlay: false });
  const key = c.listeners.find(x => x[0] === 'keydown')[1];
  key({ key: '?', target: { tagName: 'INPUT' }, preventDefault() {}, stopPropagation() {} });
  assert.equal(c.els.jgk, undefined, 'typing a ? in a box does nothing');
  key({ key: '?', target: { tagName: 'BODY' }, preventDefault() {}, stopPropagation() {} });
  assert.ok(c.els.jgk, 'the sheet opens');
  assert.match(c.els.jgk.innerHTML, /<kbd>Ctrl\+G<\/kbd><span>Open GO/);
  const rows = c.win.jhGoKeys._sheet.reduce((n, g) => n + g[1].length, 0);
  assert.ok(rows >= 20, rows);
  key({ key: 'Escape', preventDefault() {}, stopPropagation() {} });
  assert.equal(c.els.jgk, undefined, 'Esc closes it');
});

test('GO keys: recent pages are kept in this browser, newest first, without GO or the home page', () => {
  const c = loadKeys({ overlay: false, path: '/liquidity.html' });
  c.win.__load();
  let pg = JSON.parse(c.store.jh_go_recent_pg);
  assert.equal(pg[0].h, '/liquidity.html');
  assert.equal(pg[0].t, 'Liquidity · Fed and Treasury net liquidity');
  c.win.jhGoKeys.rememberCommand('repo <GO>', 'Repo');
  c.win.jhGoKeys.rememberCommand('AAPL DES', 'Description');
  c.win.jhGoKeys.rememberCommand('REPO', 'Repo');
  assert.deepEqual(JSON.parse(c.store.jh_go_recent_cmd).map(x => x.c), ['REPO', 'AAPL DES']);
  const g = loadKeys({ overlay: false, path: '/bb-go.html' });
  g.win.__load();
  assert.equal(g.store.jh_go_recent_pg, undefined, 'GO itself is not a recent page');
});

test('GO page shows Recent commands and pages; GO commands are remembered when they run', () => {
  const page = read('bb-go.html');
  assert.match(page, /<div id="recent" aria-label="Recent"><\/div>\n  <div id="board"><\/div>/);
  assert.match(page, /Recent commands/);
  assert.match(page, /Recent pages/);
  assert.match(page, /\/\^\\\/\[A-Za-z0-9\._\\-\\\/\]\*\$\/\.test\(x\.h\)/, 'only plain site paths become links');
  assert.match(page, /parent\.jhBbGo\.openPage\(a\.getAttribute\("href"\), a\.textContent\)/);
  const js = read('jh-chart-bbgo.js');
  // remembered before the run: a page opened from GO on the chart replaces GO's own window (ops 8033)
  assert.match(js, /if \(BY\[p\.fn\]\) rememberRun\(p\);\n    var r = runFn\(p\.fn, p\.sym, opts\);/);
  assert.match(js, /else if \(BY\[p\.fn\]\) \{ try \{ if \(before === null\) localStorage\.removeItem\("jh_go_recent_cmd"\)/);
  assert.match(js, /gk\.src = "\/jh-go-keys\.js\?v=20261216"/);
  assert.match(read('jh-nav-drawer.js'), /gk\.src = "\/jh-go-keys\.js\?v=20261216"/);
});

test("GO uses the whole page width when full screen (Khalid 2026-12-16: too much space at the margins)", () => {
  const html = require("fs").readFileSync(require("path").join(__dirname, "..", "bb-go.html"), "utf8");
  assert.match(html, /\.gofs \.wrap\{max-width:none;padding:8px 14px 24px\}/);
  assert.match(html, /\.gofs \.top\{padding:6px 0 5px\}/);
  assert.doesNotMatch(html, /\.gofs \.wrap\{padding-right:64px\}/);
});

test("GO keeps a command center bar with a way back to the chart (Khalid 2026-12-16)", () => {
  const fs = require("fs"), path = require("path");
  const html = fs.readFileSync(path.join(__dirname, "..", "bb-go.html"), "utf8");
  assert.match(html, /<header class="gocc" id="gocc" aria-label="Command center">/);
  assert.match(html, /id="gocc-chart"[^>]*>&#9664; Chart</);
  assert.match(html, /id="gocc-menu"/);
  assert.match(html, /location\.href = "\/chart\.html"/);
  assert.match(html, /html\.go-framed \.gocc\{display:none\}/);
  const js = fs.readFileSync(path.join(__dirname, "..", "jh-chart-bbgo.js"), "utf8");
  assert.match(js, /id=wsgob title='Back to the chart'/);
  assert.match(js, /getElementById\("wsgob"\); if \(gob\) gob\.onclick = shut/);
});
