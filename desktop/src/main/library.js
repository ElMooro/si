'use strict';
// Every data series JustHodl holds (about 2.1 million: stocks, funds, futures, forex, crypto, indices, bonds, economy,
// options, datasets) for the Ctrl+K search. The search runs the site's own jh-search-lib.js (the same lookup chart.html
// and data.html use), copied into the app at build time, inside a small sandbox whose only outside door is fetch. It reads
// the static index files that justhodl-search-library writes once a day (data/search-lib/ on the public bucket), so typing
// never asks a server to search. A result opens on the chart by its id; a dataset opens its page in the data library.

const fs = require('fs');
const vm = require('vm');

const CATS = [['s', 'Stocks'], ['f', 'Funds'], ['u', 'Futures'], ['x', 'Forex'], ['c', 'Crypto'], ['i', 'Indices'],
  ['b', 'Bonds'], ['e', 'Economy'], ['o', 'Options'], ['d', 'Datasets']];
const CAT_OK = new Set(CATS.map(c => c[0]));
const MAX_Q = 120, MAX_LIMIT = 100, SEARCH_WAIT = 25000;

const str = (v, n) => (typeof v === 'string' ? v.slice(0, n || 400) : v == null ? '' : String(v).slice(0, n || 400));

// One result for the trip to the search box: plain fields only.
function cleanRow(r) {
  if (!r || !r.id) return null;
  const cat = CAT_OK.has(r.cat) ? r.cat : 'e';
  return { id: str(r.id, 240), sym: str(r.sym || r.id, 120), name: str(r.name, 300), cat, src: str(r.src, 120), info: str(r.info, 80), head: !!r.head };
}

// A dataset opens in the data library: /library.html?p=<provider>&ds=<id> (the provider is the id's prefix).
function datasetHref(id) {
  id = String(id || '');
  const p = id.indexOf(':') > 0 ? id.split(':')[0].toLowerCase() : 'instrument';
  return '/library.html?p=' + encodeURIComponent(p) + '&ds=' + encodeURIComponent(id);
}

class SeriesLibrary {
  constructor({ files, fetch, log, wait }) {
    this.files = files || [];
    this.fetch = fetch;
    this.log = log || (() => {});
    this.wait = Number(wait) > 0 ? Number(wait) : SEARCH_WAIT;
    this.lib = null;
    this.file = '';
    this.version = '';
  }
  // Runs the lookup code in a sandbox: it sees fetch and the language's own built-ins, nothing of Node or Electron.
  load() {
    if (this.lib) return this.lib;
    for (const f of this.files) {
      let code;
      try { code = fs.readFileSync(f, 'utf8'); } catch (e) { continue; }
      try {
        const box = { fetch: (url, opts) => this.fetch(String(url), { cache: (opts && opts.cache) || 'default' }) };
        box.window = box;
        vm.createContext(box);
        vm.runInContext(code, box, { filename: 'jh-search-lib.js', timeout: 2000 });
        if (box.JHSearchLib && typeof box.JHSearchLib.search === 'function') {
          this.lib = box.JHSearchLib; this.file = f; this.version = str(box.JHSearchLib.VERSION, 20);
          this.log(`library: search ${this.version} from ${f}`);
          return this.lib;
        }
      } catch (e) { this.log('library: ' + e.message); }
    }
    this.log('library: no search code');
    return null;
  }
  // {rows, total, counts, capped} for a query and an optional category letter. An empty query gives the category's
  // most used series (the S&P 500 and the well-known names first).
  async search(q, opts = {}) {
    const lib = this.load();
    const cat = CAT_OK.has(opts.cat) ? opts.cat : '';
    const limit = Math.max(1, Math.min(MAX_LIMIT, Number(opts.limit) || 40));
    q = str(q, MAX_Q).trim();
    if (!lib) return { rows: [], total: 0, counts: {}, error: 'The series search is not in this build.' };
    try {
      // A lookup always answers: after this.wait ms (25 s) it says it could not read the series, and the search box asks again.
      let timer;
      const r = await Promise.race([lib.search(q, { cat, limit }),
        new Promise((_, no) => { timer = setTimeout(() => no(new Error('no answer in ' + this.wait / 1000 + ' s')), this.wait); })])
        .finally(() => clearTimeout(timer));
      const rows = ((r && r.rows) || []).map(cleanRow).filter(Boolean).slice(0, limit);
      const counts = {};
      for (const [k, v] of Object.entries((r && r.counts) || {})) if (CAT_OK.has(k) && Number.isFinite(v)) counts[k] = v;
      return { q, cat, rows, total: Number(r && r.total) || rows.length, counts, capped: !!(r && r.capped) };
    } catch (e) {
      this.log('library search: ' + e.message);
      return { q, cat, rows: [], total: 0, counts: {}, error: 'The series search could not be read just now.' };
    }
  }
  // How many series each category holds, from the live manifest.
  async info() {
    const lib = this.load();
    if (!lib) return null;
    try {
      const m = await lib.manifest();
      const counts = {};
      for (const c of (m && m.categories) || []) if (CAT_OK.has(c.id) && Number.isFinite(c.n)) counts[c.id] = c.n;
      return { docs: Number(m && m.docs) || 0, counts, asOf: str(m && m.generated_at, 40), version: this.version };
    } catch (e) {
      this.log('library manifest: ' + e.message);
      return null;
    }
  }
}

module.exports = { SeriesLibrary, CATS, cleanRow, datasetHref };
