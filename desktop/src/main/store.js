'use strict';
// Small JSON settings file in the user's app-data folder (window size, tabs, favourites, ...).
const fs = require('fs');
const path = require('path');
const F = require('../shared/favs');

const DEFAULTS = {
  bounds: { width: 1600, height: 960 },
  maximized: true,
  sidebarCollapsed: false,
  collapsedSections: [],
  favorites: [],          // item ids in his order: 'desk:plumbing', 'page:/x.html', 'engine:name'
  favColors: {},          // item id -> 'red' | 'orange' | 'yellow' | 'green' | 'blue'
  favFilter: '',          // '' = all favourites, or one colour
  recent: [],             // item ids, newest first
  tabs: [],               // urls of the page tabs open when the app closed (chart tab is always first)
  activeTab: 0,
  deskOpens: 'chart',     // 'chart' = a desk opens inside chart.html, 'tab' = in its own tab
  zoom: {},               // pathname -> zoom factor
  workspaces: [], priceAlerts: [],         // saved sets of tabs: { name, chart, urls, active, saved }
  watchState: {},         // reading id -> band or label at the last look (to spot changes)
  watchLog: [],           // what changed, newest first
  watchNotify: {},        // reading id -> false when its toast is turned off
  remindScope: 'us',      // release reminders: 'us' | 'all' | 'off'
  reminded: [],           // calendar events already reminded
  iconOrder: { order: [], ts: 0 },  // Khalid 2026-12-19: his order of the left bar icons (ids), newest copy wins with the site
  names: { v: 1, m: {} },  // Khalid 2026-12-28: the names he gave his tickers and lists (src/shared/names.js), item by item the newer one
  watchIcons: { ts: 0 },  // Khalid 2026-12-27: his order of the watchlist icons on the right (src/shared/watchrail.js), kept the same way
};

class Store {
  constructor(dir) {
    this.file = path.join(dir, 'settings.json');
    this.data = { ...DEFAULTS };
    try {
      const raw = JSON.parse(fs.readFileSync(this.file, 'utf8'));
      if (raw && typeof raw === 'object') this.data = { ...DEFAULTS, ...raw };
    } catch (e) { /* first run */ }
    const c = F.clean(this.data.favorites, this.data.favColors);   // older settings had favourites without colours
    this.data.favorites = c.favorites; this.data.favColors = c.colors;
    if (this.data.favFilter && this.data.favFilter !== 'none' && !F.isColor(this.data.favFilter)) this.data.favFilter = '';
    this._t = null;
  }
  get(k) { return this.data[k]; }
  set(k, v) { this.data[k] = v; this.save(); }
  save() {
    clearTimeout(this._t);
    this._t = setTimeout(() => this.flush(), 400);
  }
  flush() {
    clearTimeout(this._t);
    try {
      fs.mkdirSync(path.dirname(this.file), { recursive: true });
      fs.writeFileSync(this.file + '.tmp', JSON.stringify(this.data, null, 1));
      fs.renameSync(this.file + '.tmp', this.file);
    } catch (e) { /* settings are best effort */ }
  }
  pushRecent(id) {
    const r = [id, ...(this.data.recent || []).filter(x => x !== id)].slice(0, 30);
    this.set('recent', r);
  }
  toggleFavorite(id) {
    const f = this.data.favorites || [];
    if (f.includes(id)) return this.removeFavorite(id), false;
    this.set('favorites', [...f, id]);
    return true;
  }
  _favs(r) { this.data.favorites = r.favorites; this.data.favColors = r.colors; this.save(); }
  setFavoriteColor(id, color) { this._favs(F.setColor(this.data.favorites, this.data.favColors, id, color)); }
  removeFavorite(id) { this._favs(F.remove(this.data.favorites, this.data.favColors, id)); }
  // how: -1 / +1 = one step up or down inside its colour; { target, after } = drop next to another favourite
  moveFavorite(id, how) {
    const f = this.data.favorites, c = this.data.favColors;
    const next = typeof how === 'number' ? F.step(f, c, id, how) : how && typeof how.target === 'string' ? F.place(f, c, id, how.target, !!how.after) : f;
    this.set('favorites', next);
  }
  setFavoriteFilter(v) { this.set('favFilter', v === 'none' || F.isColor(v) ? v : ''); }
}

module.exports = { Store, DEFAULTS };
