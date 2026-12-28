// Khalid 2026-12-15: Bloomberg GO first in the side bar, Command Center opens GO, and GO commands can be starred and
// colour-tagged with the side bar's own five colours, in the side bar's own store (and the desktop app's favourites).
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const root = path.join(__dirname, '..');
const drawer = fs.readFileSync(path.join(root, 'jh-nav-drawer.js'), 'utf8');
const page = fs.readFileSync(path.join(root, 'bb-go.html'), 'utf8');
const shell = fs.readFileSync(path.join(root, 'desktop/src/renderer/shell.js'), 'utf8');
const main = fs.readFileSync(path.join(root, 'desktop/src/main/main.js'), 'utf8');
const preload = fs.readFileSync(path.join(root, 'desktop/src/preload/page.js'), 'utf8');

test('the blue Command Center link opens Bloomberg GO, not the home or sign-in page', () => {
  assert.match(drawer, /<a class="jhc-cc" href="\/bb-go\.html"[^>]*>COMMAND CENTER →<\/a>/);
  assert.doesNotMatch(drawer, /class="jhc-cc" href="\/"/);
});

test('GO is pinned above Favorites in the site side bar and in the app left bar', () => {
  const at = drawer.indexOf('class="jhnav-go');
  assert.ok(at > 0 && at < drawer.indexOf('jhnav-favgroup">'), 'GO comes before Favorites');
  assert.match(drawer, /href="\/bb-go\.html" title="Every engine by command"/);
  const go = shell.indexOf('id="go-item"'), home = shell.indexOf('id="home-item" data-icon="home" title');
  assert.ok(go > 0 && go < home, 'GO comes before Chart in the app');
  // Khalid 2026-12-19: GO, Chart and the coloured icons can be dragged; until he moves them GO stays first, then Chart
  // Khalid 2026-12-21: "Put the icon for it below go" - top tool categories (Buy checklist) sit between GO and Chart
  // Khalid 2026-12-27: his AI icons right underneath Chart. The first places are worked out by firstOrder, shared by the app and the site.
  assert.match(shell, /const ICON_DEFAULT = [^\n]*JHToolCats\.firstOrder\(\['go', 'home'\]\.concat\(QUICK\.map\(x => x\.q\)\)\)/); assert.match(drawer, /t\.firstOrder\(defs\.map/);
  const T = require(path.join(root, 'jh-tool-cats.js')), first = T.firstOrder(['go', 'home', 'heatmaps'].concat(T.cats.map((c) => c.id)));
  assert.equal(first[0], 'go', 'GO first'); assert.deepEqual(first.slice(1, first.indexOf('home')), T.cats.filter((c) => c.top).map((c) => c.id), 'then the top categories, then Chart by default');
  assert.match(shell, /closest\('#go-item'\)\) \{ jh\.open\(\{ type: 'desk', key: 'go' \}/);
});

test('the side bar keeps five distinct colours, the same as the app, safe from the reskin', () => {
  const m = /var TAG_HEX = \{([^}]*)\}/.exec(drawer);
  const hex = {};
  m[1].replace(/(\w+):"#"\+"([0-9a-f]{6})"/g, (_, k, v) => { hex[k] = v; });
  assert.deepEqual(hex, { red: 'ff2d55', orange: 'ff8f1f', yellow: 'ffea00', green: '3dff5a', blue: '1fb4ff' });
  const favs = require(path.join(root, 'desktop/src/shared/favs.js'));
  favs.COLORS.forEach(c => assert.equal('#' + hex[c.key], c.hex));
  for (const k of Object.keys(hex)) assert.match(page, new RegExp(k + ': "#" \\+ "' + hex[k] + '"'));
  const reskin = /(?<![&\w])#([0-9a-fA-F]{8}|[0-9a-fA-F]{6}|[0-9a-fA-F]{4}|[0-9a-fA-F]{3})\b/;
  assert.doesNotMatch(m[0], reskin);
});

test('the side bar store is shared with GO and tells it about every change', () => {
  assert.match(drawer, /window\.jhNav = \{ favs:/);
  assert.match(drawer, /function setFavColor\(h, color\)/);
  assert.equal((drawer.match(/favsChanged\(\);/g) || []).length >= 4, true);
  assert.match(drawer, /\/\^\\\/chart\\\.html\\\?fn=\(\[A-Z0-9\]\+\)\$\//);
});

test('the side bar store sets, recolours and removes a GO favourite', () => {
  const vm = require('vm');
  const store = {};
  const ctx = { window: {}, document: { readyState: 'complete', documentElement: { setAttribute() {} }, getElementById: () => null,
      querySelector: () => null, querySelectorAll: () => [], createElement: () => ({ setAttribute() {}, appendChild() {}, addEventListener() {}, classList: { add() {}, remove() {}, contains() { return false; } }, style: {} }),
      head: { appendChild() {}, prepend() {} }, body: { appendChild() {}, insertBefore() {}, firstChild: null }, addEventListener() {} },
    localStorage: { getItem: k => (k in store ? store[k] : null), setItem: (k, v) => { store[k] = String(v); }, key: () => null, length: 0 },
    sessionStorage: { getItem: () => '1', setItem() {} }, location: { pathname: '/bb-go.html', reload() {} }, navigator: {},
    fetch: () => new Promise(() => {}), setTimeout, clearTimeout, setInterval: () => 0, Event: function (n) { this.type = n; } };
  store.jh_sw_gen = '3372';
  ctx.window = ctx; ctx.window.dispatchEvent = () => {}; ctx.window.addEventListener = () => {};
  const src = drawer.replace('  if (document.readyState === "loading") {', '  if (false) {').replace(/\n    inject\(\);\n  \}/, '\n  }');
  vm.runInNewContext(src, ctx);
  const nav = ctx.jhNav;
  nav.set('/repo.html', 'red');
  assert.deepEqual(Array.from(nav.favs()), ['/repo.html']);
  assert.deepEqual(Array.from(nav.tags()['/repo.html']), ['red']);
  nav.set('/repo.html', 'blue');
  assert.deepEqual(Array.from(nav.tags()['/repo.html']), ['blue']);
  nav.set('/chart.html?fn=GP', '');
  assert.deepEqual(Array.from(nav.favs()), ['/chart.html?fn=GP', '/repo.html']);
  assert.equal(nav.tags()['/chart.html?fn=GP'], undefined);
  nav.set('/repo.html', null);
  assert.deepEqual(Array.from(nav.favs()), ['/chart.html?fn=GP']);
  assert.equal(nav.tags()['/repo.html'], undefined);
});

test('the GO page draws Favourites first with a star on every command and the colour picker', () => {
  const sec = page.indexOf("id='g-fav'"), pop = page.indexOf("id='g-popular'");
  assert.ok(sec > 0 && sec < pop, 'Favourites before Popular');
  // the card itself is drawn by jh-go-cards.js, which his watchlist pages use too
  const go = require('../jh-go-cards.js'), c = go.card({ code: 'GP', name: 'Price chart', attrs: "data-fn='GP'" });
  assert.match(page, /JHGoCards\.card\(/);
  assert.match(c, /^<button class='fn' type=button data-fn='GP'><b>GP<\/b><span>Price chart<\/span><i class=st title='Star or colour-tag'/);
  assert.match(page, /function keyOf\(f\) \{ return f\.href \|\| "\/chart\.html\?fn=" \+ f\.id; \}/);
  assert.match(page, /jhNav\.set\(h, color\)/);
  assert.match(page, /jhDesktop\.setFavorite\(h, color\)/);
  assert.match(page, /Take the star off/);
  assert.match(page, /addEventListener\("contextmenu"/);
  assert.match(page, /\.grp:not\(\.pop\):not\(\.fav\) \.fn:not\(\.hide\)/, 'Enter never jumps to a favourite copy');
});

test('the app lets a justhodl.ai page read and set only its page favourites', () => {
  assert.match(preload, /favorites: \(\) => ipcRenderer\.invoke\('page:favs'\)/);
  assert.match(preload, /setFavorite: \(path, color\) => ipcRenderer\.invoke\('page:fav'/);
  assert.match(main, /ipcMain\.handle\('page:fav', \(e, p, color\) => \{\n    if \(!fromSitePage\(e\)\) return null;/);
  const fn = new Function(/function favPagePath\(p\) \{[\s\S]*?\n\}/.exec(main)[0] + '; return favPagePath;')();
  assert.equal(fn('/repo.html'), '/repo.html');
  assert.equal(fn('/chart.html?fn=GP'), '/chart.html?fn=GP');
  assert.equal(fn('/chart.html?fn=GP&x=1'), '');
  assert.equal(fn('//evil.example/x'), '');
  assert.equal(fn('https://evil.example/'), '');
  assert.equal(fn('/../x'), '');
  assert.match(shell, /fm \? fm\[1\] \+ ' <GO> on the chart'/);
});
