'use strict';
/* global jh, JHIcon, JHSearch */
// Ctrl+K search over every chart desk, page, engine, open tab and app action.
const P = { mode: 'all', all: [], results: [], sel: 0, prefs: {}, tabs: { tabs: [] } };
const $ = (s) => document.querySelector(s);
const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const MODES = [['all', 'All'], ['desks', 'Chart desks'], ['pages', 'Pages'], ['engines', 'Engines'], ['tabs', 'Open tabs'], ['actions', 'Actions']];
const KIND_OF_MODE = { desks: 'desk', pages: 'page', engines: 'engine', tabs: 'tab', actions: 'action' };
const KIND_LABEL = { desk: 'Chart desk', page: 'Page', engine: 'Engine', tab: 'Tab', action: 'Action', chart: 'Chart' };
const KIND_ICON = { desk: 'desk', page: 'page', engine: 'engine', tab: 'tab', action: 'action', chart: 'chart' };
// Typing a ticker offers it as a chart: in a new tab (TradingView's chart tabs) or on the chart in view.
function tickerOf(q) {
  const t = String(q || '').trim();
  if (!(/^\^?[A-Za-z]{1,5}([.\-=][A-Za-z0-9]{1,4})?!?$/.test(t) || /^[A-Za-z_]{2,12}:[A-Za-z0-9_.\-=!^]{1,24}$/.test(t))) return '';
  return t.toUpperCase();
}
function chartRows(q) {
  const sym = tickerOf(q);
  if (!sym) return [];
  return [
    { kind: 'chart', id: 'chart:new:' + sym, title: `${sym} in a new chart tab`, subtitle: 'Each tab keeps its own ticker. Ctrl+T opens one any time.', chart: sym, how: 'new' },
    { kind: 'chart', id: 'chart:show:' + sym, title: `${sym} on the chart in view`, subtitle: 'Switches the ticker of the chart you are looking at', chart: sym, how: 'show' },
  ];
}

const ACTIONS = [
  ['Go to the chart', 'home chart main', () => jh.home()],
  ['New chart tab', 'new chart tab ticker symbol ctrl t', () => jh.newChart()],
  ['One chart', 'layout single chart', () => jh.chartLayout(1)],
  ['Two charts side by side', 'layout split two charts multi', () => jh.chartLayout(2)],
  ['Four charts', 'layout grid four charts multi', () => jh.chartLayout(4)],
  ['Show or hide the menu', 'sidebar collapse toggle', () => jh.setSidebar(!P.prefs.sidebarCollapsed)],
  ['Chart desks open inside the chart', 'setting desk open mode overlay', () => jh.setDeskOpens('chart')],
  ['Chart desks open in their own tab', 'setting desk open mode tab', () => jh.setDeskOpens('tab')],
  ['Save the open tabs as a workspace', 'workspace save tabs layout set session', () => jh.askWorkspace()],
  ['New price alert', 'price alert level above below notify toast background', () => jh.askAlert()],
  ['Check price alerts now', 'price alerts check refresh quotes', () => jh.checkAlerts()],
  ['Alerts and reminders', 'alerts toast notification reminder release calendar watch settings', () => jh.alertsMenu()],
  ['Read the live readings again', 'watch refresh early warning regime smart money cycle market strip', () => jh.refreshWatch()],
  ['Refresh the menu', 'reload index update menu', () => jh.refreshIndex()],
  ['Check for app updates', 'update version', () => jh.checkUpdate()],
  ['Reload this page', 'refresh reload', () => jh.reload()],
];

function build(index, tabs) {
  const out = [];
  if (index) {
    for (const d of index.desks) {
      out.push({ kind: 'desk', id: 'desk:' + d.key, title: d.title, subtitle: [d.subtitle, d.label && d.label !== d.title ? 'chart button: ' + d.label : ''].filter(Boolean).join(' · '),
        keywords: d.key + ' desk chart ' + (d.label || ''), glyph: d.glyph, item: { type: 'desk', key: d.key } });
    }
    for (const p of index.pages) {
      out.push({ kind: 'page', id: 'page:' + p.href, title: p.title, subtitle: [p.category, p.href].filter(Boolean).join(' · '),
        keywords: p.href.replace(/[/.-]/g, ' '), item: { type: 'page', href: p.href, title: p.title } });
    }
    for (const e of index.engines) {
      const short = e.name.replace(/^justhodl-/, '');
      out.push({ kind: 'engine', id: 'engine:' + e.name, title: short, subtitle: e.page ? 'opens ' + e.page : 'engine output', keywords: e.name.replace(/-/g, ' '),
        item: { type: 'engine', name: e.name } });
    }
  }
  for (const t of (tabs && tabs.tabs) || []) {
    out.push({ kind: 'tab', id: 'tab:' + t.id, title: t.pinned ? 'Chart' : t.title, subtitle: t.url, keywords: 'tab open', tabId: t.id });
  }
  for (const w of (P.prefs && P.prefs.workspaces) || []) {
    out.push({ kind: 'action', id: 'ws:' + w.name, title: `Open workspace: ${w.name}`, subtitle: `The chart and ${w.tabs} other tab${w.tabs === 1 ? '' : 's'}. Your current tabs close.`,
      keywords: 'workspace open restore ' + w.name, run: () => jh.openWorkspace(w.name) });
  }
  ACTIONS.forEach(([title, kw, run], i) => out.push({ kind: 'action', id: 'action:' + i, title, keywords: kw, run }));
  return out;
}

function highlight(text, q) {
  const words = JHSearch.norm(q).split(' ').filter(w => w.length > 1);
  let h = esc(text);
  for (const w of words) {
    const i = h.toLowerCase().indexOf(w);
    if (i >= 0 && !/[<>&]/.test(h.slice(i, i + w.length))) h = h.slice(0, i) + '<mark>' + h.slice(i, i + w.length) + '</mark>' + h.slice(i + w.length);
  }
  return h;
}

function pool() {
  const k = KIND_OF_MODE[P.mode];
  return k ? P.all.filter(x => x.kind === k) : P.all.filter(x => x.kind !== 'tab' || P.tabs.tabs.length > 1);
}

function run() {
  const q = $('#q').value;
  const items = pool();
  let groups;
  if (!q.trim()) {
    if (P.mode === 'all') {
      const byId = new Map(P.all.map(x => [x.id, x]));
      const fav = JHFavs.sorted(P.prefs.favorites || [], P.prefs.favColors || {}).map(id => byId.get(id)).filter(Boolean);
      const rec = (P.prefs.recent || []).map(id => byId.get(id)).filter(Boolean).filter(x => !fav.includes(x)).slice(0, 8);
      const desks = P.all.filter(x => x.kind === 'desk').slice(0, 12);
      groups = [['Favourites', fav], ['Recent', rec], ['Chart desks', desks], ['Actions', P.all.filter(x => x.kind === 'action')]];
    } else {
      const sorted = items.slice().sort((a, b) => String(a.title).localeCompare(String(b.title)));
      groups = [[MODES.find(m => m[0] === P.mode)[1], sorted.slice(0, 400)]];
    }
  } else {
    const found = JHSearch.search(items, q, 80), charts = P.mode === 'all' ? chartRows(q) : [];
    // a ticker typed in capitals, or one that matches nothing else, goes first; otherwise it follows the three best matches
    const first = charts.length && (q.trim() === q.trim().toUpperCase() || !found.length);
    groups = charts.length ? (first ? [['Chart', charts], ['', found]] : [['', found.slice(0, 3)], ['Chart', charts], ['', found.slice(3)]]) : [['', found]];
  }
  P.results = [];
  let h = '';
  for (const [name, list] of groups) {
    if (!list.length) continue;
    if (name) h += `<div class="grp">${esc(name)}</div>`;
    for (const x of list) {
      const i = P.results.length;
      P.results.push(x);
      const k = x.kind === 'desk' && x.glyph ? `<span>${esc(x.glyph)}</span>` : JHIcon(KIND_ICON[x.kind]);
      h += `<div class="row ${x.kind}" data-i="${i}" role="option"><span class="k">${k}</span><span class="txt"><div class="t">${highlight(x.title, q)}</div>` +
        (x.subtitle ? `<div class="s">${highlight(x.subtitle, q)}</div>` : '') + `</span><span class="badge">${KIND_LABEL[x.kind]}</span></div>`;
    }
  }
  $('#list').innerHTML = h || `<div class="empty">Nothing matches “${esc(q)}”. Try fewer letters, or another filter.</div>`;
  const total = items.length;
  $('#count').textContent = q.trim() ? `${P.results.length} of ${total}` : `${total} ${P.mode === 'all' ? 'items' : ''}`.trim();
  P.sel = 0;
  paintSel();
}

function paintSel() {
  document.querySelectorAll('.row.sel').forEach(r => r.classList.remove('sel'));
  const r = document.querySelector(`.row[data-i="${P.sel}"]`);
  if (r) { r.classList.add('sel'); r.scrollIntoView({ block: 'nearest' }); }
}

function renderFilters() {
  const counts = {};
  for (const x of P.all) counts[x.kind] = (counts[x.kind] || 0) + 1;
  $('#filters').innerHTML = MODES.map(([m, label]) => {
    const n = m === 'all' ? '' : `<span class="n">${counts[KIND_OF_MODE[m]] || 0}</span>`;
    return `<button data-m="${m}" class="${m === P.mode ? 'on' : ''}">${label}${n}</button>`;
  }).join('');
}

function choose(i, newTab) {
  const x = P.results[i];
  if (!x) return;
  if (x.kind === 'action') { jh.closePalette(); x.run(); return; }
  if (x.kind === 'tab') { jh.activateTab(x.tabId); return; }
  if (x.kind === 'chart') { if (x.how === 'show' && !newTab) jh.showChart(x.chart); else jh.newChart(x.chart); return; }
  jh.open(x.item, { newTab: !!newTab });
}

function setMode(m) { P.mode = m; renderFilters(); run(); $('#q').focus(); }

$('#q').addEventListener('input', run);
document.addEventListener('keydown', (e) => {
  if (e.key === 'Escape') { e.preventDefault(); jh.closePalette(); return; }
  if (e.key === 'ArrowDown') { e.preventDefault(); P.sel = Math.min(P.sel + 1, P.results.length - 1); paintSel(); return; }
  if (e.key === 'ArrowUp') { e.preventDefault(); P.sel = Math.max(P.sel - 1, 0); paintSel(); return; }
  if (e.key === 'PageDown') { e.preventDefault(); P.sel = Math.min(P.sel + 10, P.results.length - 1); paintSel(); return; }
  if (e.key === 'PageUp') { e.preventDefault(); P.sel = Math.max(P.sel - 10, 0); paintSel(); return; }
  if (e.key === 'Enter') { e.preventDefault(); choose(P.sel, e.ctrlKey || e.metaKey || e.shiftKey); return; }
  if (e.key === 'Tab') {
    e.preventDefault();
    const i = MODES.findIndex(m => m[0] === P.mode);
    setMode(MODES[(i + (e.shiftKey ? -1 : 1) + MODES.length) % MODES.length][0]);
  }
});
document.addEventListener('mousemove', (e) => { const r = e.target.closest('.row'); if (r && Number(r.dataset.i) !== P.sel) { P.sel = Number(r.dataset.i); paintSel(); } });
document.addEventListener('click', (e) => {
  if (e.target.id === 'backdrop') { jh.closePalette(); return; }
  const f = e.target.closest('#filters button');
  if (f) { setMode(f.dataset.m); return; }
  const r = e.target.closest('.row');
  if (r) choose(Number(r.dataset.i), e.ctrlKey || e.metaKey || e.shiftKey);
});
document.addEventListener('auxclick', (e) => { const r = e.target.closest('.row'); if (r && e.button === 1) choose(Number(r.dataset.i), true); });

jh.onPaletteOpen((o) => {
  P.prefs = o.prefs || {};
  P.tabs = o.tabs || { tabs: [] };
  P.all = build(o.index, P.tabs);
  P.mode = o.mode || 'all';
  $('#q').value = o.query || '';
  renderFilters();
  run();
  $('#q').focus();
  $('#q').select();
});
jh.onPrefs((p) => { P.prefs = p; });
