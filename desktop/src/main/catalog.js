'use strict';
// The app's index of everything it can open. Order of trust: fresh download -> last good copy on disk -> copy shipped in the app.
const fs = require('fs');
const path = require('path');
const { INDEX_URLS, INDEX_REFRESH_MS } = require('./config');

const SCHEMA = 'jh-desktop-index.v1';

function valid(ix) {
  return ix && ix.schema === SCHEMA && Array.isArray(ix.desks) && ix.desks.length > 0 && Array.isArray(ix.sections);
}

class Catalog {
  constructor({ cacheDir, bundledFile, fetchImpl, onChange, log }) {
    this.cacheFile = path.join(cacheDir, 'app-index.json');
    this.bundledFile = bundledFile;
    this.fetch = fetchImpl;
    this.onChange = onChange || (() => {});
    this.log = log || (() => {});
    this.index = null;
    this.source = 'none';
    this.timer = null;
  }

  loadLocal() {
    for (const [file, source] of [[this.cacheFile, 'saved'], [this.bundledFile, 'built-in']]) {
      try {
        const ix = JSON.parse(fs.readFileSync(file, 'utf8'));
        if (valid(ix)) { this.index = ix; this.source = source; return true; }
      } catch (e) { /* try next */ }
    }
    return false;
  }

  async refresh() {
    for (const url of INDEX_URLS) {
      try {
        const r = await this.fetch(url + '?t=' + Date.now(), { cache: 'no-store' });
        if (!r.ok) { this.log(`index ${url} -> ${r.status}`); continue; }
        const ix = await r.json();
        if (!valid(ix)) { this.log(`index ${url} -> not a valid index`); continue; }
        const changed = !this.index || ix.generated_at !== this.index.generated_at || this.source !== 'live';
        this.index = ix;
        this.source = 'live';
        try {
          fs.mkdirSync(path.dirname(this.cacheFile), { recursive: true });
          fs.writeFileSync(this.cacheFile, JSON.stringify(ix));
        } catch (e) { /* cache is best effort */ }
        if (changed) this.onChange(this.index, this.source);
        return true;
      } catch (e) {
        this.log(`index ${url} -> ${e && e.message}`);
      }
    }
    return false;
  }

  start() {
    this.loadLocal();
    this.refresh();
    this.timer = setInterval(() => this.refresh(), INDEX_REFRESH_MS);
  }

  stop() { clearInterval(this.timer); }
}

module.exports = { Catalog, valid, SCHEMA };
