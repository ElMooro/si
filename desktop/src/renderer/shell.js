'use strict';
/* global jh, JHIcon */
// The app's frame: top bar with tabs, the menu on the left (built from the menu index), status bar.
const S = { index: null, source: '', tabs: { tabs: [], active: null }, prefs: {}, update: { state: 'off' }, version: '', site: '' };
const $ = (s) => document.querySelector(s);
const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const X_ICON = '<svg viewBox="0 0 24 24"><path d="M6 6l12 12M18 6L6 18"/></svg>';
const CHEV = '<svg class="chev" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M6 9l6 6 6-6"/></svg>';

function deskByKey(k) { return S.index && S.index.desks.find(d => d.key === k); }
function itemId(it) { return it.type === 'desk' ? 'desk:' + it.key : it.type === 'page' ? 'page:' + it.href : 'engine:' + it.name; }
function itemFromId(id) {
  const i = id.indexOf(':');
  const type = id.slice(0, i), v = id.slice(i + 1);
  if (type === 'desk') { const d = deskByKey(v); return d && { type: 'desk', key: v, title: d.title, glyph: d.glyph }; }
  if (type === 'page') { const p = S.index && S.index.pages.find(x => x.href === v); return { type: 'page', href: v, title: (p && p.title) || v.replace(/^\//, '').replace(/\.html$/, '') }; }
  if (type === 'engine') return { type: 'engine', name: v, title: v };
  return null;
}
function itemLabel(it) {
  if (it.type === 'desk') { if (it.title) return it.title; const d = deskByKey(it.key); return d ? d.title : it.key; }
  if (it.type === 'page') return it.title || it.href;
  return it.title || it.name;
}
function itemTip(it) {
  if (it.type === 'desk') { const d = deskByKey(it.key); return d ? `${d.title}${d.subtitle ? ' · ' + d.subtitle : ''}\nOpens inside the chart. Ctrl+click opens it in its own tab.` : ''; }
  if (it.type === 'page') return `${it.title || ''}\n${it.href}\nCtrl+click opens a new tab.`;
  return it.name;
}

function favColor(id) { return JHFavs.colorOf(S.prefs.favColors, id); }
function isFav(id) { return (S.prefs.favorites || []).includes(id); }

function itemHtml(it, opts = {}) {
  const id = itemId(it);
  const fav = isFav(id), col = fav ? favColor(id) : '';
  const d = it.type === 'desk' ? deskByKey(it.key) : null;
  const glyph = d && d.glyph ? esc(d.glyph) : (it.type === 'page' ? '•' : it.type === 'engine' ? '◦' : '');
  const style = col ? ` style="--tag:${JHFavs.hexOf(col)}"` : '';
  const favTip = fav ? `Favourite${col ? ' · ' + col : ''}. Click to change its colour or remove it` : 'Add to favourites';
  const moves = opts.inFav ? `<button class="a-up" title="Move up">${JHIcon('up')}</button><button class="a-down" title="Move down">${JHIcon('down')}</button>` : '';
  return `<div class="it${col ? ' tagged' : ''}" role="button" tabindex="0" data-id="${esc(id)}"${opts.inFav ? ` draggable="true" data-fav="${esc(col || 'none')}"` : ''}${style} title="${esc(itemTip(it))}">` +
    `<span class="gl">${glyph}</span><span class="lb">${esc(itemLabel(it))}</span>` +
    `<span class="acts">${moves}<button class="a-tab" title="Open in a new tab">${JHIcon('newtab')}</button>` +
    `<button class="a-fav ${fav ? 'fav-on' : ''}" title="${esc(favTip)}">${JHIcon('star')}</button></span></div>`;
}

function sectionHtml(id, title, icon, items, opts = {}) {
  if (!items.length && !opts.keepEmpty) return '';
  const closed = (S.prefs.collapsedSections || []).includes(id);
  return `<div class="sec ${closed ? 'closed' : ''}" data-sec="${esc(id)}">` +
    `<button class="sec-h" title="${esc(title)}">${JHIcon(icon)}<span>${esc(title)}</span><span class="n">${opts.count != null ? opts.count : items.length}</span>${CHEV}</button>` +
    `<div class="sec-b">${opts.top || ''}${items.map(x => itemHtml(x, opts)).join('')}${opts.bottom || ''}</div></div>`;
}

// Favourites: grouped by colour (red on top), a row of colour buttons to show one colour, his order inside each colour.
function favSectionHtml() {
  const ids = S.prefs.favorites || [];
  if (!ids.length) return '';
  const cols = S.prefs.favColors || {}, n = JHFavs.counts(ids, cols);
  let filter = S.prefs.favFilter || '';
  if (filter && !n[filter]) filter = '';
  const chip = (k, label, hex, count) => `<button class="fchip${filter === k ? ' on' : ''}" data-ffilter="${k}" title="${esc(label)} (${count})"${hex ? ` style="--tag:${hex}"` : ''}>` +
    (hex ? '<i></i>' : `<span>${esc(label)}</span>`) + `<b>${count}</b></button>`;
  const chips = `<div class="fchips">${chip('', 'All', '', n.all)}` +
    JHFavs.COLORS.map(c => chip(c.key, c.name + (c.hint ? ' · ' + c.hint : ''), c.hex, n[c.key])).join('') +
    (n.none ? chip('none', 'No colour', '', n.none).replace('<span>No colour</span>', '<span>☆</span>') : '') + '</div>';
  const items = JHFavs.visible(ids, cols, filter).map(itemFromId).filter(Boolean);
  const empty = items.length ? '' : '<div class="fempty">No favourites in this colour yet.</div>';
  return sectionHtml('_fav', 'Favourites', 'star', items, { keepEmpty: true, inFav: true, count: n.all, top: chips, bottom: empty });
}

// The colour picker opens in place under a menu item.
function closePicker() { const p = document.getElementById('fav-picker'); if (p) p.remove(); }
function openPicker(row) {
  closePicker();
  const id = row.dataset.id, fav = isFav(id), cur = fav ? favColor(id) : '';
  const p = document.createElement('div');
  p.id = 'fav-picker';
  p.dataset.for = id;
  p.innerHTML = `<div class="fp-t">${fav ? 'Colour tag' : 'Add to favourites with a colour'}</div><div class="fp-row">` +
    JHFavs.COLORS.map(c => `<button class="fp-c${cur === c.key ? ' on' : ''}" data-fcolor="${c.key}" style="--tag:${c.hex}" title="${esc(c.name + (c.hint ? ' · ' + c.hint : ''))}"></button>`).join('') +
    `<button class="fp-none${fav && !cur ? ' on' : ''}" data-fcolor="" title="${fav ? 'No colour' : 'Add without a colour'}">☆</button></div>` +
    (fav ? '<button class="fp-rm" data-fremove="1">Remove from favourites</button>' : '');
  row.after(p);
  const r = p.getBoundingClientRect(), box = $('#side-scroll').getBoundingClientRect();
  if (r.bottom > box.bottom) $('#side-scroll').scrollTop += r.bottom - box.bottom + 8;
}

function renderSidebar() {
  const ix = S.index;
  const el = $('#side-scroll');
  if (!ix) { el.innerHTML = '<div style="padding:12px;color:var(--tx3)">Menu not loaded yet.</div>'; return; }
  let h = `<button class="home-item" id="home-item" title="${esc(ix.home.title || 'Chart')} (Ctrl+H)">${JHIcon('chart')}<span>${esc(ix.home.title || 'Chart')}</span></button>`;
  h += favSectionHtml();
  const rec = (S.prefs.recent || []).map(itemFromId).filter(Boolean).slice(0, 6);
  h += sectionHtml('_recent', 'Recent', 'clock', rec);
  for (const s of ix.sections) h += sectionHtml(s.id, s.title, s.icon || 'grid', s.items);
  const c = ix.counts || {};
  h += `<div class="lib">` +
    `<button class="it" data-lib="desks" title="Every chart desk">${JHIcon('desk')}<span class="lb">All chart desks</span><span class="n">${c.desks || ix.desks.length}</span></button>` +
    `<button class="it" data-lib="pages" title="Every page on justhodl.ai">${JHIcon('page')}<span class="lb">All pages</span><span class="n">${c.pages || ix.pages.length}</span></button>` +
    `<button class="it" data-lib="engines" title="Every engine">${JHIcon('engine')}<span class="lb">All engines</span><span class="n">${c.engines || ix.engines.length}</span></button>` +
    `</div>`;
  const keep = el.scrollTop;
  el.innerHTML = h;
  el.scrollTop = keep;
  markActive();
}

function activeTab() { return S.tabs.tabs.find(t => t.id === S.tabs.active); }
function pathOf(u) { try { return new URL(u).pathname; } catch (e) { return ''; } }

function markActive() {
  const t = activeTab();
  const p = t && !t.pinned ? pathOf(t.url) : '';
  document.querySelectorAll('#side-scroll .it[data-id]').forEach(b => b.classList.toggle('on', !!p && b.dataset.id === 'page:' + p));
}

// A chart tab reads like TradingView's: the ticker, then the interval (the main chart keeps its chart icon).
function tabLabel(t) {
  if (t.symbol) return `<span class="t"><span class="sym">${esc(t.symbol)}</span>${t.tf ? `<span class="tf">${esc(t.tf)}</span>` : ''}</span>`;
  return `<span class="t">${esc(t.pinned ? 'Chart' : (t.title || pathOf(t.url)))}</span>`;
}
// 2026-12-11: the tabs sit in their own strip that scrolls sideways (mouse wheel too) once they no longer fit, like a browser.
// The + stays in view outside it, and the tab you are on is always scrolled into view.
function showActiveTab() {
  const list = document.querySelector('#tabs .tablist');
  const on = list && list.querySelector('.tab.on');
  if (!on) return;
  const a = on.offsetLeft - list.offsetLeft, b = a + on.offsetWidth;
  if (a < list.scrollLeft) list.scrollLeft = a;
  else if (b > list.scrollLeft + list.clientWidth) list.scrollLeft = b - list.clientWidth;
}
window.addEventListener('resize', showActiveTab);
function renderTabs() {
  const el = $('#tabs');
  const prev = el.querySelector('.tablist');
  const keep = prev ? prev.scrollLeft : 0;
  el.innerHTML = '<div class="tablist">' + S.tabs.tabs.map(t => {
    const lead = t.loading ? '<span class="spin"></span>' : (t.pinned || t.symbol != null ? JHIcon('chart') : '');
    const tip = t.symbol ? `${t.symbol} chart${t.tf ? ' · ' + t.tf : ''}` : (t.title || '');
    return `<div class="tab ${t.id === S.tabs.active ? 'on' : ''} ${t.pinned ? 'pinned' : ''} ${t.failed || t.crashed ? 'failed' : ''}" data-tab="${esc(t.id)}" title="${esc(tip + '\n' + t.url)}" draggable="${t.pinned ? 'false' : 'true'}">` +
      `${lead}${tabLabel(t)}${t.pinned ? '' : `<button class="x" title="Close (Ctrl+W)">${X_ICON}</button>`}</div>`;
  }).join('') + `</div><button class="newtab" id="newtab" title="New chart tab (Ctrl+T)">${JHIcon('plus')}</button>`;
  el.querySelector('.tablist').scrollLeft = keep;
  showActiveTab();
  const t = activeTab();
  $('#back').disabled = !(t && t.canBack);
  $('#fwd').disabled = !(t && t.canForward);
  $('#st-page').textContent = t ? (pathOf(t.url) + (t.zoom && t.zoom !== 100 ? `  ·  zoom ${t.zoom}%` : '')) : '';
  markActive();
}

function ago(iso) {
  const ms = Date.now() - Date.parse(iso);
  if (!isFinite(ms)) return '';
  const m = Math.round(ms / 60000);
  if (m < 1) return 'just now';
  if (m < 60) return m + ' min ago';
  const h = Math.round(m / 60);
  if (h < 48) return h + ' h ago';
  return Math.round(h / 24) + ' days ago';
}

function renderStatus() {
  const ix = S.index;
  const cls = S.source === 'live' ? 'live' : 'old';
  const src = { live: 'live', saved: 'saved copy', 'built-in': 'built-in copy', none: 'none' }[S.source] || S.source;
  $('#st-index').innerHTML = ix ? `<span class="dot ${cls}"></span>Menu ${esc(src)}, built ${esc(ago(ix.generated_at))}` : 'Menu not loaded';
  $('#st-index').title = ix ? `Menu index ${ix.generated_at}${ix.commit ? ' · ' + ix.commit.slice(0, 7) : ''}\nClick to refresh.` : '';
  $('#st-version').textContent = 'v' + S.version;
  const u = S.update || {};
  let uh = '';
  if (u.state === 'downloading') uh = `Downloading update ${u.percent ? Math.round(u.percent) + '%' : ''}`;
  else if (u.state === 'ready') uh = `<button id="restart-update">Restart to update to ${esc(u.next || 'the new version')}</button>`;
  else if (u.state === 'error') uh = 'Update check failed';
  $('#st-update').innerHTML = uh;
}

function applyPrefs() {
  document.body.classList.toggle('side-collapsed', !!S.prefs.sidebarCollapsed);
}

// ---------- events ----------
document.addEventListener('click', (e) => {
  const tgt = e.target;
  const tab = tgt.closest('.tab');
  if (tab) {
    if (tgt.closest('.x')) { jh.closeTab(tab.dataset.tab); return; }
    jh.activateTab(tab.dataset.tab); return;
  }
  const fp = tgt.closest('#fav-picker');
  if (fp) {
    const c = tgt.closest('[data-fcolor]');
    if (c) { jh.setFavoriteColor(fp.dataset.for, c.dataset.fcolor); closePicker(); }
    else if (tgt.closest('[data-fremove]')) { jh.removeFavorite(fp.dataset.for); closePicker(); }
    return;
  }
  closePicker();
  const fc = tgt.closest('[data-ffilter]');
  if (fc) { const v = fc.dataset.ffilter; jh.setFavoriteFilter((S.prefs.favFilter || '') === v ? '' : v); return; }
  const it = tgt.closest('.it');
  if (it && it.dataset.lib) { jh.openPalette(it.dataset.lib, ''); return; }
  if (it && it.dataset.id) {
    const item = itemFromId(it.dataset.id);
    if (!item) return;
    if (tgt.closest('.a-fav')) { openPicker(it); return; }
    if (tgt.closest('.a-up')) { jh.moveFavorite(it.dataset.id, -1); return; }
    if (tgt.closest('.a-down')) { jh.moveFavorite(it.dataset.id, 1); return; }
    const newTab = !!tgt.closest('.a-tab') || e.ctrlKey || e.metaKey || e.shiftKey;
    jh.open(item, { newTab }); return;
  }
  const sh = tgt.closest('.sec-h');
  if (sh) {
    const sec = sh.parentElement;
    if (document.body.classList.contains('side-collapsed')) { jh.setSidebar(false); if (sec.classList.contains('closed')) { sec.classList.remove('closed'); jh.setSection(sec.dataset.sec, false); } return; }
    const closed = sec.classList.toggle('closed');
    jh.setSection(sec.dataset.sec, closed);
    return;
  }
  if (tgt.closest('#newtab')) { jh.newChart(); return; }
  const lay = tgt.closest('[data-layout]');
  if (lay) { jh.chartLayout(Number(lay.dataset.layout)); return; }
  if (tgt.closest('#chart-menu')) { jh.chartMenu(); return; }
  if (tgt.closest('#home-item')) { jh.home(); return; }
  if (tgt.closest('#search-btn')) { jh.openPalette('all', ''); return; }
  if (tgt.closest('#back')) { jh.back(); return; }
  if (tgt.closest('#fwd')) { jh.forward(); return; }
  if (tgt.closest('#reload')) { jh.reload(); return; }
  if (tgt.closest('#menu-btn')) { jh.appMenu(); return; }
  if (tgt.closest('#collapse-btn')) { jh.setSidebar(!S.prefs.sidebarCollapsed); return; }
  if (tgt.closest('#restart-update')) { jh.installUpdate(); return; }
  if (tgt.closest('#st-index')) { jh.refreshIndex(); return; }
});
document.addEventListener('auxclick', (e) => {
  if (e.button !== 1) return;
  const tab = e.target.closest('.tab');
  if (tab) { jh.closeTab(tab.dataset.tab); return; }
  const it = e.target.closest('.it[data-id]');
  if (it) { const item = itemFromId(it.dataset.id); if (item) jh.open(item, { newTab: true }); }
});
document.addEventListener('contextmenu', (e) => {
  const tab = e.target.closest('.tab');
  if (tab) { e.preventDefault(); jh.tabMenu(tab.dataset.tab); return; }
  const it = e.target.closest('.it[data-id]');
  if (it) { e.preventDefault(); openPicker(it); }
});
document.addEventListener('keydown', (e) => { if (e.key === 'Escape') closePicker(); });
// drag tabs to reorder
let dragId = null;
document.addEventListener('wheel', (e) => {
  const list = e.target.closest && e.target.closest('#tabs .tablist');
  if (!list || list.scrollWidth <= list.clientWidth) return;
  list.scrollLeft += Math.abs(e.deltaY) > Math.abs(e.deltaX) ? e.deltaY : e.deltaX;
  e.preventDefault();
}, { passive: false });
// drag favourites up and down (inside one colour, so red always stays on top)
let favDrag = null;
function favDropTarget(e) {
  const t = e.target.closest && e.target.closest('.sec[data-sec="_fav"] .it[data-fav]');
  if (!favDrag || !t || t.dataset.id === favDrag.id || t.dataset.fav !== favDrag.col) return null;
  const r = t.getBoundingClientRect();
  return { el: t, after: e.clientY > r.top + r.height / 2 };
}
function clearDropMarks() { document.querySelectorAll('.drop-before,.drop-after,.dragging').forEach(x => x.classList.remove('drop-before', 'drop-after', 'dragging')); }
document.addEventListener('dragstart', (e) => {
  const f = e.target.closest && e.target.closest('.sec[data-sec="_fav"] .it[data-fav]');
  if (f) { closePicker(); favDrag = { id: f.dataset.id, col: f.dataset.fav }; f.classList.add('dragging'); e.dataTransfer.effectAllowed = 'move'; e.dataTransfer.setData('text/plain', f.dataset.id); return; }
  const t = e.target.closest && e.target.closest('.tab'); if (t) { dragId = t.dataset.tab; e.dataTransfer.effectAllowed = 'move'; }
});
document.addEventListener('dragend', () => { favDrag = null; clearDropMarks(); });
document.addEventListener('dragover', (e) => {
  if (favDrag) {
    const d = favDropTarget(e);
    document.querySelectorAll('.drop-before,.drop-after').forEach(x => x.classList.remove('drop-before', 'drop-after'));
    if (d) { e.preventDefault(); d.el.classList.add(d.after ? 'drop-after' : 'drop-before'); }
    return;
  }
  if (dragId && e.target.closest('.tab')) e.preventDefault();
});
document.addEventListener('drop', (e) => {
  if (favDrag) {
    const d = favDropTarget(e);
    if (d) { e.preventDefault(); jh.moveFavorite(favDrag.id, { target: d.el.dataset.id, after: d.after }); }
    favDrag = null; clearDropMarks();
    return;
  }
  const t = e.target.closest('.tab');
  if (!dragId || !t) return;
  e.preventDefault();
  const to = S.tabs.tabs.findIndex(x => x.id === t.dataset.tab);
  jh.moveTab(dragId, to);
  dragId = null;
});
setInterval(renderStatus, 60000);

(async function boot() {
  const s = await jh.init();
  if (!s) return;
  Object.assign(S, { index: s.index, source: s.indexSource, tabs: s.tabs, prefs: s.prefs, update: s.update, version: s.version, site: s.site });
  document.body.classList.toggle('mac', s.platform === 'darwin');
  $('#layout-1').innerHTML = JHIcon('layout1'); $('#layout-2').innerHTML = JHIcon('layout2'); $('#layout-4').innerHTML = JHIcon('layout4'); $('#chart-menu').innerHTML = JHIcon('tools');
  applyPrefs(); renderSidebar(); renderTabs(); renderStatus();
  jh.onTabs((t) => { S.tabs = t; renderTabs(); });
  jh.onIndex((x) => { S.index = x.index; S.source = x.source; renderSidebar(); renderStatus(); });
  jh.onPrefs((p) => { const favChanged = JSON.stringify([p.favorites, p.favColors, p.favFilter, p.recent]) !== JSON.stringify([S.prefs.favorites, S.prefs.favColors, S.prefs.favFilter, S.prefs.recent]); S.prefs = p; applyPrefs(); if (favChanged) renderSidebar(); });
  jh.onUpdate((u) => { S.update = u; renderStatus(); });
  $('#stage-hint').textContent = '';
})();
