'use strict';
// One WebContentsView per tab. Tab 'chart' is chart.html, always first and never closed.
const { WebContentsView, shell, Menu, clipboard } = require('electron');
const path = require('path');
const { classify, decide, toSiteUrl, samePage, chartState, chartUrl } = require('./links');

let nextId = 1;

class Tabs {
  constructor({ win, session, xSession, pagePreload, offlineFile, store, homeUrl, getBounds, onState, onKey, onSignIn, log, freeGb, now }) {
    this.win = win;
    this.session = session;
    this.xSession = xSession; // X's tabs only
    this.pagePreload = pagePreload;
    this.offlineFile = offlineFile;
    this.store = store;
    this.homeUrl = homeUrl;
    this.getBounds = getBounds;
    this.onState = onState || (() => {});
    this.onKey = onKey || (() => false);
    this.onSignIn = onSignIn || (() => {}); // a page tried to open a sign-in page
    this.log = log || (() => {});
    this.tabs = [];
    this.activeId = null;
    this._emitT = null;
    // Resting tabs (Khalid 2027-01-01: "My system is very slow and isnt loading"; the app's test showed one chart tab holding 1.1 to
    // 2.4 GB, and his laptop has 16 GB). A tab he hasn't looked at for a while gives back its memory: its page is swapped for a
    // small local one, and the page opens again at the same address the moment he comes back to it. The main chart never rests.
    this.freeGb = freeGb || (() => 99);
    this.now = now || Date.now;
    this.restAfterMs = 20 * 60 * 1000;      // not looked at for 20 minutes
    this.restTightMs = 2 * 60 * 1000;       // or 2 minutes while memory is short
    this.tightGb = 2.5;
  }

  // ---------- create / close / switch ----------
  create(url, { pinned = false, activate = true, id = null, title = '', asleep = false } = {}) {
    const x = classify(toSiteUrl(url)) === 'x' && !!this.xSession; // X: its own session and no bridge to the app
    const view = new WebContentsView({
      webPreferences: {
        ...(x ? { session: this.xSession } : { session: this.session, preload: this.pagePreload }),
        contextIsolation: true,
        nodeIntegration: false,
        sandbox: true,
        spellcheck: false,
        backgroundThrottling: true,
      },
    });
    view.setBackgroundColor('#000000');
    const tab = {
      id: id || 't' + (nextId++), view, pinned, url: toSiteUrl(url), title: title || 'Loading…',
      loading: true, failed: false, crashed: false, x, chart: x ? null : chartState(toSiteUrl(url)), seenAt: this.now(),
    };
    this.tabs.push(tab);
    this.win.contentView.addChildView(view);
    view.setVisible(false);
    this._wire(tab);
    // Tabs brought back when the app starts rest until he opens them, so the app doesn't open a dozen pages at once.
    if (asleep && !pinned && !activate) { tab.asleep = true; tab.loading = false; tab.restedAt = this.now(); view.webContents.loadFile(this.offlineFile, { query: { url: tab.url, code: 'asleep', desc: '' } }).catch(() => {}); }
    else view.webContents.loadURL(tab.url).catch(() => {});
    if (activate) this.activate(tab.id); else this.emit();
    return tab;
  }

  get(id) { return this.tabs.find(t => t.id === id); }
  get active() { return this.get(this.activeId); }
  get chart() { return this.tabs.find(t => t.pinned); }

  activate(id) {
    const tab = this.get(id);
    if (!tab) return;
    const was = this.active;
    if (was && was.id !== id) was.seenAt = this.now();
    this.activeId = id;
    tab.seenAt = this.now();
    if (tab.asleep) this.wake(tab);
    for (const t of this.tabs) t.view.setVisible(t.id === id);
    this.layout();
    if (!this.overlayOpen) tab.view.webContents.focus();
    this.emit();
  }

  close(id) {
    const i = this.tabs.findIndex(t => t.id === id);
    if (i < 0 || this.tabs[i].pinned) return;
    const [tab] = this.tabs.splice(i, 1);
    try { this.win.contentView.removeChildView(tab.view); } catch (e) { /* gone */ }
    try { tab.view.webContents.close(); } catch (e) { /* gone */ }
    if (this.activeId === id) {
      const next = this.tabs[Math.min(i, this.tabs.length - 1)] || this.chart;
      if (next) this.activate(next.id);
    } else this.emit();
  }

  cycle(step) {
    if (!this.tabs.length) return;
    const i = this.tabs.findIndex(t => t.id === this.activeId);
    const n = this.tabs[(i + step + this.tabs.length) % this.tabs.length];
    this.activate(n.id);
  }

  nth(n) {
    const t = n === 9 ? this.tabs[this.tabs.length - 1] : this.tabs[n - 1];
    if (t) this.activate(t.id);
  }

  move(id, toIndex) {
    const i = this.tabs.findIndex(t => t.id === id);
    if (i < 0 || this.tabs[i].pinned) return;
    const [t] = this.tabs.splice(i, 1);
    this.tabs.splice(Math.max(1, Math.min(toIndex, this.tabs.length)), 0, t);
    this.emit();
  }

  // Open a site page: reuse a tab already showing it, else a new tab.
  open(url, { newTab = false, background = false } = {}) {
    const full = toSiteUrl(url);
    if (!newTab) {
      const same = this.tabs.find(t => !t.pinned && samePage(t.url, full));
      if (same) {
        if (same.asleep) same.url = full;
        else if (same.url !== full) same.view.webContents.loadURL(full).catch(() => {});
        this.activate(same.id);
        return same;
      }
    }
    return this.create(full, { activate: !background });
  }

  // An X address asked for by one of our own pages: the X tab already open goes there, so tabs don't pile up. A post being
  // written is never replaced, and a new post always gets a tab of its own.
  openX(url, { activate = true } = {}) {
    const writing = (u) => /\/(?:intent|compose)\//.test(u || '');
    const t = writing(url) ? null : this.tabs.filter(q => q.x && !writing(q.url) && !writing(q.view.webContents.getURL())).pop();
    if (!t) return this.create(url, { activate });
    t.url = url;
    if (t.asleep) t.asleep = false;
    t.view.webContents.loadURL(url).catch(() => {});
    if (activate) this.activate(t.id);
    return t;
  }

  // ---------- resting tabs ----------
  // May this tab rest? Not the main chart, not the one in view, not one still opening, playing sound or holding a post being written.
  canRest(t) {
    if (!t || t.pinned || t.asleep || t.id === this.activeId || t.loading || t.failed || t.crashed) return false;
    const wc = t.view.webContents;
    if (wc.isDestroyed() || (wc.isCurrentlyAudible && wc.isCurrentlyAudible())) return false;
    if (/\/(?:intent|compose)\//.test(wc.getURL() || '')) return false;
    return true;
  }
  rest(id, why = '') {
    const t = this.get(id);
    if (!this.canRest(t)) return false;
    const wc = t.view.webContents;
    const u = wc.getURL();
    if (u && !u.startsWith('file:')) t.url = u;      // where he was, the chart's symbol and interval included
    t.asleep = true;
    t.restedAt = this.now();
    wc.loadFile(this.offlineFile, { query: { url: t.url, code: 'asleep', desc: '' } }).catch(() => {});
    this.log(`tab rests (${why || 'not looked at'}): ${t.chart ? 'chart' : 'page'}`);
    this.emit();
    return true;
  }
  wake(t) {
    if (!t || !t.asleep) return;
    t.asleep = false;
    t.woke = true;   // the history of the resting page is cleared once the page is back
    t.view.webContents.loadURL(t.url).catch(() => {});
  }
  // Called every minute: tabs he hasn't looked at for 20 minutes rest, and while memory is short, the ones not looked at for
  // 2 minutes, the longest unseen first, until there is room again.
  restIdle() {
    const now = this.now(), tight = this.freeGb() < this.tightGb;
    const list = this.tabs.filter(t => this.canRest(t)).sort((a, b) => (a.seenAt || 0) - (b.seenAt || 0));
    let n = 0;
    for (const t of list) {
      const unseen = now - (t.seenAt || 0);
      if (unseen >= this.restAfterMs) { if (this.rest(t.id, 'not looked at for 20 minutes')) n++; }
      else if (tight && unseen >= this.restTightMs && n < 3) { if (this.rest(t.id, 'memory short')) n++; }
    }
    return n;
  }
  startResting() {
    clearInterval(this.restT);
    this.restT = setInterval(() => { try { this.restIdle(); } catch (e) { /* next minute */ } }, 60 * 1000);
    if (this.restT.unref) this.restT.unref();
  }

  // ---------- chart tabs (one ticker per tab, like TradingView) ----------
  // A new tab with chart.html on that symbol. Each chart tab keeps its own symbol and interval in its address.
  openChart(symbol, { tf = '', activate = true } = {}) {
    return this.create(chartUrl(symbol, tf), { activate });
  }
  // The symbol on the chart the user is looking at (the active tab when it is a chart, else the main chart).
  currentChart() {
    const a = this.active;
    if (a && a.chart) return a;
    return this.chart;
  }
  // Runs a small script in the active chart tab (layouts, studies). Returns the script's answer.
  async inChart(js) {
    const t = this.currentChart();
    if (!t) return null;
    if (t.id !== this.activeId) this.activate(t.id);
    try { return await t.view.webContents.executeJavaScript(js, true); } catch (e) { return null; }
  }

  // ---------- chart desks ----------
  // Opens a chart desk inside chart.html the way the chart's own button does (so the chart's symbol goes with it).
  async openDeskInChart(desk) {
    const chart = this.chart;
    if (!chart) return 'no-chart';
    this.activate(chart.id);
    const wc = chart.view.webContents;
    if (!/\/chart\.html/.test(wc.getURL() || '')) {
      await wc.loadURL(this.homeUrl).catch(() => {});
    }
    const js = `(function(k,b){try{if(b){var e=document.getElementById(b);if(e){e.click();return 'button';}}` +
      `if(typeof window.jhOpenWorkspace==='function'){window.jhOpenWorkspace(k);return 'workspace';}return 'wait';}` +
      `catch(x){return 'error:'+(x&&x.message)}})(${JSON.stringify(desk.key)},${JSON.stringify(desk.button || '')})`;
    const deadline = Date.now() + 60000;
    while (Date.now() < deadline) {
      let r = 'wait';
      try { r = await wc.executeJavaScript(js, true); } catch (e) { r = 'wait'; }
      if (r !== 'wait') { this.log(`desk ${desk.key} -> ${r}`); return r; }
      await new Promise(res => setTimeout(res, 400));
    }
    // The chart never became ready: fall back to the desk's own page.
    this.open(desk.href, { newTab: false });
    return 'page';
  }

  closeChartDesk() {
    const chart = this.chart;
    if (!chart) return;
    chart.view.webContents.executeJavaScript(
      "(function(){var o=document.getElementById('ws-overlay');if(o&&o.className==='on'){var x=document.getElementById('wsx');if(x)x.click();return true}return false})()", true
    ).catch(() => {});
  }

  // ---------- navigation ----------
  back() { const t = this.active; if (t && t.view.webContents.navigationHistory.canGoBack()) t.view.webContents.navigationHistory.goBack(); }
  forward() { const t = this.active; if (t && t.view.webContents.navigationHistory.canGoForward()) t.view.webContents.navigationHistory.goForward(); }
  reload(hard) {
    const t = this.active;
    if (!t) return;
    if (t.failed || t.crashed || t.asleep) { t.failed = t.crashed = t.asleep = false; t.view.webContents.loadURL(t.url).catch(() => {}); return; }
    if (hard) t.view.webContents.reloadIgnoringCache(); else t.view.webContents.reload();
  }
  home() { const c = this.chart; if (c) { this.activate(c.id); if (!/\/chart\.html/.test(c.view.webContents.getURL())) c.view.webContents.loadURL(this.homeUrl).catch(() => {}); } }
  zoom(dir) {
    const t = this.active;
    if (!t) return;
    const wc = t.view.webContents;
    const z = dir === 0 ? 1 : Math.max(0.5, Math.min(2.5, Math.round((wc.getZoomFactor() + dir * 0.1) * 10) / 10));
    wc.setZoomFactor(z);
    const zooms = { ...(this.store.get('zoom') || {}) };
    try { zooms[new URL(t.url).pathname] = z; } catch (e) { /* ignore */ }
    this.store.set('zoom', zooms);
    this.emit();
  }
  devtools() { const t = this.active; if (t) t.view.webContents.toggleDevTools(); }

  // ---------- layout ----------
  layout() {
    const b = this.getBounds();
    for (const t of this.tabs) t.view.setBounds(b);
  }

  // ---------- state for the shell ----------
  state() {
    return {
      active: this.activeId,
      tabs: this.tabs.map(t => {
        const nh = t.view.webContents.navigationHistory;
        return {
          id: t.id, title: t.title, url: t.url, pinned: t.pinned, loading: t.loading,
          symbol: t.chart ? t.chart.symbol || '' : null, tf: t.chart ? t.chart.tf || '' : null,
          failed: t.failed, crashed: t.crashed, asleep: !!t.asleep,
          canBack: !!(nh && nh.canGoBack()), canForward: !!(nh && nh.canGoForward()),
          zoom: Math.round(t.view.webContents.getZoomFactor() * 100),
        };
      }),
    };
  }
  emit() {
    clearTimeout(this._emitT);
    this._emitT = setTimeout(() => {
      this.onState(this.state());
      const keep = this.tabs.filter(t => !t.pinned && !t.failed);
      this.store.set('tabs', keep.map(t => t.url));
      this.store.set('tabTitles', Object.fromEntries(keep.filter(t => t.title && t.title !== 'Loading…').map(t => [t.url, t.title])));
      const i = this.tabs.findIndex(t => t.id === this.activeId);
      this.store.set('activeTab', Math.max(0, i));
    }, 30);
  }

  // ---------- per-view wiring ----------
  _wire(tab) {
    const wc = tab.view.webContents;
    const onNav = (url) => {
      if (!url || url.startsWith('file:')) return;
      tab.url = url;
      tab.chart = tab.x ? null : chartState(url);
      try {
        const z = (this.store.get('zoom') || {})[new URL(url).pathname];
        if (z) wc.setZoomFactor(z);
      } catch (e) { /* ignore */ }
      this.emit();
    };
    wc.on('page-title-updated', (e, title) => { if (tab.asleep) return; tab.title = tab.x ? String(title || 'X').slice(0, 120) : cleanPageTitle(title); this.emit(); });
    // Khalid 2027-01-01 ("My system is very slow and isnt loading", a tab stuck on Loading over a black page): a page whose first screen has not come
    // after 45 seconds is stopped and says so, with Try again, instead of staying black.
    wc.on('did-start-navigation', (e, u0, inPlace, isMain) => {
      const url = (e && e.url) || u0, main = e && typeof e.isMainFrame === 'boolean' ? e.isMainFrame : isMain, same = e && typeof e.isSameDocument === 'boolean' ? e.isSameDocument : inPlace;
      if (!main || same) return;
      tab.dom = false; clearTimeout(tab.slowT);
      if (!url || String(url).startsWith('file:')) return;
      tab.slowT = setTimeout(() => {
        if (tab.dom || !tab.loading || wc.isDestroyed()) return;
        tab.failed = true; tab.title = 'Taking too long';
        try { wc.stop(); } catch (x) { /* gone */ }
        wc.loadFile(this.offlineFile, { query: { url: String(url), code: 'slow', desc: '' } }).catch(() => {});
        this.emit();
      }, this.slowMs || 45000);
      if (tab.slowT.unref) tab.slowT.unref();
    });
    wc.on('dom-ready', () => {
      tab.dom = true; clearTimeout(tab.slowT);
      if (tab.woke && !String(wc.getURL()).startsWith('file:')) { tab.woke = false; try { wc.navigationHistory.clear(); } catch (e) { /* older Electron */ } }
    });
    wc.on('did-start-loading', () => { if (!tab.asleep) { tab.loading = true; this.emit(); } });
    wc.on('did-stop-loading', () => { tab.loading = false; this.emit(); });
    wc.on('did-navigate', (e, url) => { if (!url.startsWith('file:')) tab.failed = false; onNav(url); });
    wc.on('did-navigate-in-page', (e, url, isMain) => { if (isMain) onNav(url); });

    wc.setWindowOpenHandler(({ url, disposition }) => {
      const to = decide(tab.x, url, 'window');
      if (to === 'popup') return { action: 'allow', overrideBrowserWindowOptions: { parent: this.win, width: 520, height: 680, autoHideMenuBar: true, webPreferences: { contextIsolation: true, nodeIntegration: false, sandbox: true } } };
      if (to === 'tab') {
        const bg = disposition === 'background-tab';
        setImmediate(() => (!tab.x && classify(url) === 'x' ? this.openX(url, { activate: !bg }) : this.create(url, { activate: !bg })));
      } else if (to === 'link') {
        this.onSignIn();
      } else if (to === 'browser') {
        shell.openExternal(url).catch(() => {});
      }
      return { action: 'deny' };
    });
    // X's sign-in window: it may go to the sign-in page and back to X, nowhere else, and opens nothing itself.
    wc.on('did-create-window', (pop) => {
      pop.webContents.setWindowOpenHandler(() => ({ action: 'deny' }));
      const keep = (e, url) => { if (decide(true, url, 'here') !== 'stay') e.preventDefault(); };
      pop.webContents.on('will-navigate', keep);
      pop.webContents.on('will-redirect', keep);
    });
    const guard = (e, url, isInPlace, isMainFrame) => {
      if (isMainFrame === false) return;
      const to = decide(tab.x, url, 'here');
      if (to === 'stay') return;
      e.preventDefault();
      if (to === 'tab') setImmediate(() => this.openX(url)); // X, asked for in one of our own tabs
      else if (to === 'link') this.onSignIn();
      else if (to === 'browser') shell.openExternal(url).catch(() => {});
    };
    wc.on('will-navigate', (e, url) => guard(e, url, false, true));
    wc.on('will-redirect', (e, url, isInPlace, isMainFrame) => guard(e, url, isInPlace, isMainFrame));

    wc.on('did-fail-load', (e, code, desc, url, isMainFrame) => {
      if (!isMainFrame || code === -3 /* aborted */) return;
      tab.failed = true;
      tab.title = 'Not connected';
      wc.loadFile(this.offlineFile, { query: { url: url || tab.url, code: String(code), desc: String(desc || '') } }).catch(() => {});
      this.emit();
    });
    wc.on('render-process-gone', (e, details) => {
      if (details.reason === 'clean-exit') return;
      clearTimeout(tab.hungT);
      const hung = tab.hung; tab.hung = false;
      // A tab out of view that crashed (most often out of memory) rests, and opens again when he comes back to it.
      if (tab.id !== this.activeId && !tab.pinned) {
        tab.asleep = true; tab.restedAt = this.now();
        wc.loadFile(this.offlineFile, { query: { url: tab.url, code: 'asleep', desc: '' } }).catch(() => {});
        this.log(`tab out of view stopped (${details.reason}): it rests`);
        this.emit();
        return;
      }
      // The page in view starts again by itself once; if it stops again within two minutes, he is told, with Reload.
      if (!hung && this.now() - (tab.restartedAt || 0) > 2 * 60 * 1000) {
        tab.restartedAt = this.now();
        this.log(`page stopped (${details.reason}): started again`);
        setTimeout(() => { if (!wc.isDestroyed()) wc.loadURL(tab.url).catch(() => {}); }, 800);
        return;
      }
      tab.crashed = true;
      tab.title = hung ? 'Not answering' : 'Page stopped';
      wc.loadFile(this.offlineFile, { query: { url: tab.url, code: hung ? 'hung' : 'crash', desc: details.reason } }).catch(() => {});
      this.emit();
    });
    // A page that stops answering for 45 seconds is stopped, so it can't hold the whole app; the one in view says so, with Reload.
    wc.on('unresponsive', () => {
      clearTimeout(tab.hungT);
      tab.hungT = setTimeout(() => {
        if (wc.isDestroyed()) return;
        this.log('a page did not answer for 45 seconds: stopped');
        tab.hung = tab.id === this.activeId;
        try { wc.forcefullyCrashRenderer(); } catch (x) { /* gone */ }
      }, this.hungMs || 45000);
      if (tab.hungT.unref) tab.hungT.unref();
    });
    wc.on('responsive', () => { clearTimeout(tab.hungT); });

    wc.on('before-input-event', (e, input) => { if (this.onKey(input)) e.preventDefault(); });

    wc.on('context-menu', (e, p) => {
      const items = [];
      if (p.linkURL) {
        const k = classify(p.linkURL);
        if ((k === 'app' && !tab.x) || k === 'x') items.push({ label: 'Open link in new tab', click: () => this.create(p.linkURL, { activate: false }) });
        items.push({ label: 'Open link in browser', click: () => shell.openExternal(p.linkURL).catch(() => {}) });
        items.push({ label: 'Copy link', click: () => clipboard.writeText(p.linkURL) });
        items.push({ type: 'separator' });
      }
      if (p.selectionText) items.push({ role: 'copy' }, { type: 'separator' });
      if (p.isEditable) items.push({ role: 'cut' }, { role: 'copy' }, { role: 'paste' }, { type: 'separator' });
      items.push(
        { label: 'Back', enabled: wc.navigationHistory.canGoBack(), click: () => wc.navigationHistory.goBack() },
        { label: 'Forward', enabled: wc.navigationHistory.canGoForward(), click: () => wc.navigationHistory.goForward() },
        { label: 'Reload', click: () => wc.reload() },
        { type: 'separator' },
        { label: 'Open this page in browser', click: () => shell.openExternal(tab.url).catch(() => {}) },
        { label: 'Copy page address', click: () => clipboard.writeText(tab.url) },
      );
      Menu.buildFromTemplate(items).popup({ window: this.win });
    });
  }
}

function cleanPageTitle(t) {
  let s = String(t || '').trim();
  s = s.replace(/^JustHodl(?:\.AI| AI)?\s*[|·—–-]\s*/i, '');
  s = s.replace(/\s*[|·—–-]\s*JustHodl(?:\.AI| AI)?\s*$/i, '').trim();
  return s || 'JustHodl';
}

module.exports = { Tabs, cleanPageTitle };
