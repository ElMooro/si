'use strict';
// Site changes reach open pages by themselves (2026-12-14, Khalid: "Make sure updates load on the app automatically
// as soon as an update is available").
// Every deploy of justhodl.ai writes /build-manifest.json: the commit plus one hash per file (pages carry the
// content hash of every script and style they load, so a changed script changes its pages' hashes too).
// The app reads that file every few minutes with If-None-Match (an unchanged site answers 304, no body).
// When it changes, each open tab whose page changed reloads: tabs in the background at once, the tab in front
// once mouse and keys have been still for a minute (or the window is minimised), so nothing reloads under you
// mid-click. Charts keep their symbol and settings because they live in the address (#s=...).

// '/chart.html#s=NVDA' -> 'chart.html'; '/' -> 'index.html'; '/foo/' -> 'foo/index.html'; '/foo' -> 'foo.html'
function pagePath(url, origin) {
  let u;
  try { u = new URL(url); } catch (e) { return null; }
  if (origin && u.origin !== origin) return null;
  let p = decodeURIComponent(u.pathname || '/').replace(/^\/+/, '');
  if (p === '' || p.endsWith('/')) p += 'index.html';
  else if (!/\.[a-z0-9]{1,6}$/i.test(p)) p += '.html';
  return p;
}

// Files whose hash changed (or that are new) between two manifests.
function changedPaths(oldFiles, newFiles) {
  const out = new Set();
  if (!oldFiles || !newFiles) return out;
  for (const [p, h] of Object.entries(newFiles)) if (oldFiles[p] !== h) out.add(p);
  return out;
}

// For a page path, did it change? Extensionless pages are also tried as folder/index.html.
function pageChanged(path, changed, newFiles) {
  if (!path) return false;
  if (changed.has(path)) return true;
  if (newFiles && !(path in newFiles) && path.endsWith('.html')) {
    const alt = path.replace(/\.html$/, '/index.html');
    return changed.has(alt);
  }
  return false;
}

class SiteUpdates {
  constructor({ fetch, url, origin, intervalMs, idleS, tabs, reload, idleSeconds, windowAway = () => false, log = () => {}, onChange = () => {} }) {
    Object.assign(this, { fetchImpl: fetch, url, origin, intervalMs, idleS, listTabs: tabs, reloadTab: reload, idleSecondsImpl: idleSeconds, windowAway, log, onChange });
    this.commit = null;
    this.files = null;
    this.etag = null;
    this.stale = new Map();     // tab id -> page path waiting to reload
    this.reloads = 0;
    this.lastCheck = null;
    this.lastChange = null;     // { at, commit, pages }
    this.error = null;
  }

  start() {
    this.timer = setInterval(() => this.check(), this.intervalMs);
    this.applyTimer = setInterval(() => this.apply(), 15 * 1000);
    setTimeout(() => this.check(), 20 * 1000);
  }
  stop() { clearInterval(this.timer); clearInterval(this.applyTimer); }

  state() {
    return { commit: this.commit, files: this.files ? Object.keys(this.files).length : 0, lastCheck: this.lastCheck,
      lastChange: this.lastChange, waiting: [...this.stale.entries()].map(([id, path]) => ({ id, path })), reloads: this.reloads, error: this.error };
  }

  async check() {
    if (this.busy) return this.state();
    this.busy = true;
    try {
      const headers = { 'Cache-Control': 'no-cache' };
      if (this.etag) headers['If-None-Match'] = this.etag;
      const r = await this.fetchImpl(this.url, { headers, cache: 'no-store' });
      this.lastCheck = new Date().toISOString();
      if (r.status === 304) { this.error = null; return this.state(); }
      if (!r.ok) throw new Error('HTTP ' + r.status);
      const m = await r.json();
      if (!m || typeof m.files_sha256 !== 'object') throw new Error('no file list');
      this.etag = (r.headers && r.headers.get && r.headers.get('etag')) || null;
      this.error = null;
      this.take(m);
    } catch (e) {
      this.error = String(e.message || e).slice(0, 160);
    } finally {
      this.busy = false;
    }
    this.apply();
    return this.state();
  }

  // A manifest arrived (also used by tests with a made-up one).
  take(m) {
    const files = m.files_sha256 || {};
    if (!this.files) { this.files = files; this.commit = m.commit_sha || null; this.log(`site version ${String(this.commit).slice(0, 7)} (${Object.keys(files).length} files)`); return 0; }
    if (m.commit_sha && m.commit_sha === this.commit) return 0;
    const changed = changedPaths(this.files, files);
    this.files = files;
    this.commit = m.commit_sha || this.commit;
    let n = 0;
    for (const t of this.listTabs()) {
      const p = pagePath(t.url, this.origin);
      if (pageChanged(p, changed, files)) { this.stale.set(t.id, p); n++; }
    }
    this.lastChange = { at: new Date().toISOString(), commit: this.commit, files: changed.size, pages: n };
    this.log(`site updated to ${String(this.commit).slice(0, 7)}: ${changed.size} files changed, ${n} open page(s) to reload`);
    this.onChange(this.state());
    return n;
  }

  apply() {
    if (!this.stale.size) return;
    const open = new Map(this.listTabs().map(t => [t.id, t]));
    let idle = NaN;
    try { idle = this.idleSecondsImpl(); } catch (e) { /* ignore */ }
    let away = false;
    try { away = !!this.windowAway(); } catch (e) { /* ignore */ }
    for (const [id, path] of [...this.stale.entries()]) {
      const t = open.get(id);
      if (!t || pagePath(t.url, this.origin) !== path) { this.stale.delete(id); continue; }  // closed or moved on: it loads fresh anyway
      if (t.visible && !away && !(Number.isFinite(idle) && idle >= this.idleS)) continue;    // in front and in use: wait
      this.stale.delete(id);
      this.reloads++;
      this.log(`reloading ${path} (site changed)`);
      try { this.reloadTab(id); } catch (e) { this.log('reload failed: ' + e.message); }
    }
    this.onChange(this.state());
  }
}

module.exports = { SiteUpdates, pagePath, changedPaths, pageChanged };
