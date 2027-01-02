'use strict';
/* global jh, JHIcon, JHSearch */
// Ctrl+K search over every data series JustHodl holds (the search library: stocks, funds, futures, forex, crypto,
// indices, bonds, economy, options, datasets), every chart desk, page, engine, open tab and app action.
const P = { mode: 'all', all: [], results: [], sel: 0, prefs: {}, tabs: { tabs: [] }, syms: [], symVer: 0, symMap: new Map(), lib: null, libSeq: 0, libTimer: 0, libGuard: 0, libInfo: null, libWait: false };
const $ = (s) => document.querySelector(s);
const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const MODES = [['all', 'All'], ['stocks', 'Stocks'], ['funds', 'Funds'], ['futures', 'Futures'], ['forex', 'Forex'], ['crypto', 'Crypto'],
  ['indices', 'Indices'], ['bonds', 'Bonds'], ['economy', 'Economy'], ['options', 'Options'], ['datasets', 'Datasets'], ['desks', 'Chart desks'], ['pages', 'Pages'], ['engines', 'Engines'], ['tabs', 'Open tabs'], ['actions', 'Actions']];
const KIND_OF_MODE = { desks: 'desk', pages: 'page', engines: 'engine', tabs: 'tab', actions: 'action' };
const KIND_LABEL = { desk: 'Chart desk', page: 'Page', engine: 'Engine', tab: 'Tab', action: 'Action', chart: 'Chart', sym: 'Stock', series: 'Series', dataset: 'Dataset' };
const KIND_ICON = { desk: 'desk', page: 'page', engine: 'engine', tab: 'tab', action: 'action', chart: 'chart', sym: 'chart', series: 'chart', dataset: 'page' };
// The search library's categories (one letter each) and the filter chip for each.
const LIB_CAT = { stocks: 's', funds: 'f', futures: 'u', forex: 'x', crypto: 'c', indices: 'i', bonds: 'b', economy: 'e', options: 'o', datasets: 'd' };
const CAT_NAME = { s: 'Stock', f: 'Fund', u: 'Future', x: 'Forex', c: 'Crypto', i: 'Index', b: 'Bond', e: 'Economy', o: 'Options', d: 'Dataset' };
function fmtN(n) { return n >= 1e6 ? (n / 1e6).toFixed(1) + 'M' : n >= 1e4 ? Math.round(n / 1e3) + 'K' : String(n); }
// Typing a ticker offers it as a chart: in a new tab (TradingView's chart tabs) or on the chart in view.
function tickerOf(q) {
  const t = String(q || '').trim();
  if (!(/^\^?[A-Za-z]{1,5}([.\-=][A-Za-z0-9]{1,4})?!?$/.test(t) || /^[A-Za-z_]{2,12}:[A-Za-z0-9_.\-=!^]{1,24}$/.test(t))) return '';
  return t.toUpperCase();
}
// Every stock and fund the engines cover (from the app's main process), for search by name: "nvidia", "gold miners".
// Entries: [ticker, name, kind, group, size, verdict, score].
function sizeText(v) {
  if (!(v > 0)) return '';
  return v >= 1e12 ? `$${(v / 1e12).toFixed(1)}T` : v >= 1e9 ? `$${(v / 1e9).toFixed(v >= 1e10 ? 0 : 1)}B` : v >= 1e6 ? `$${(v / 1e6).toFixed(0)}M` : '';
}
function symInfo(e) {
  const v = e[5] ? e[5].charAt(0) + e[5].slice(1).toLowerCase() : '';
  return [e[3], sizeText(e[4]) ? sizeText(e[4]) + (e[2] === 'f' ? ' in assets' : '') : '', v ? `smart money: ${v}${e[6] != null ? ', score ' + (e[6] > 0 ? '+' : '') + e[6] : ''}` : ''].filter(Boolean).join(' · ');
}
// The name he gave a ticker (../shared/names.js) stands first, the usual one under it.
const mine = (id) => (typeof JHNames !== 'undefined' && JHNames.t ? JHNames.t(id) : '');
function namedRows(q) {
  if (typeof JHNames === 'undefined' || !JHNames.find) return [];
  return JHNames.find(q).filter(x => x.k === 't').slice(0, 6).map(x => ({ kind: 'sym', id: 'mine:' + x.id, title: `${x.n} · ${x.id.split(':').pop()}`, subtitle: `Your name for ${x.id}`, chart: x.id, badge: 'Yours' }));
}
function symRow(e) {
  const m = mine(e[0]);
  return { kind: 'sym', id: 'sym:' + e[0], title: `${e[0]} · ${m || e[1]}`, subtitle: [m ? e[1] : '', symInfo(e)].filter(Boolean).join(' · '), chart: e[0], badge: e[2] === 'f' ? 'Fund' : 'Stock' };
}
// Stocks and funds are separate filters, like TradingView's search chips ('symbols' still means both).
const SYM_MODES = { symbols: '', stocks: 's', funds: 'f' };
function symsOf(m) { const k = SYM_MODES[m]; return k ? P.syms.filter(e => (e[2] === 'f' ? 'f' : 's') === k) : P.syms; }
function loadSymbols() {
  if (!jh.symbols) return;
  jh.symbols(P.symVer).then((r) => {
    if (!r || r.same || !Array.isArray(r.list) || !r.list.length) return;
    P.syms = r.list; P.symVer = r.version; P.symMap = new Map(r.list.map(e => [e[0], e]));
    renderFilters(); run();
  }).catch(() => {});
}
function chartRows(q) {
  const sym = tickerOf(q);
  if (!sym) return [];
  const known = P.symMap.get(sym) || P.symMap.get(sym.replace('.', '-'));
  return [
    { kind: 'chart', id: 'chart:new:' + sym, title: `${sym} in a new chart tab`, subtitle: known ? `${known[1]} · ${symInfo(known)}` : 'Each tab keeps its own ticker. Ctrl+T opens one any time.', chart: sym, how: 'new' },
    { kind: 'chart', id: 'chart:show:' + sym, title: `${sym} on the chart in view`, subtitle: 'Switches the ticker of the chart you are looking at', chart: sym, how: 'show' },
  ];
}

// ---------- the search library: every series, looked up in the app's main process ----------
// A row opens on the chart by its id (fred:UNRATE, ^TNX, lib:dol/...); a dataset opens its page in the data library.
function libRow(r) {
  const d = r.cat === 'd';
  return { kind: d ? 'dataset' : 'series', id: 'lib:' + r.id, title: r.sym && r.sym !== r.name ? `${r.sym} · ${r.name}` : r.name || r.id,
    subtitle: [r.src, r.info].filter(Boolean).join(' · '), series: r.id, cat: r.cat, head: !!r.head, badge: CAT_NAME[r.cat] || 'Series' };
}
// One lookup per typing pause; an answer for an older query or filter is dropped.
// A lookup already on its way for the same words and filter is not asked again: a redraw for another reason (the
// stock list arriving, a tab changing) would otherwise drop its answer and start over, again and again on a busy machine.
function libWant(q, cat) {
  const l = P.lib, a = P.libAsk;
  if (P.libWait && a && a.q === q && a.cat === cat && Date.now() - a.at < 30000) return false;
  return !(l && l.q === q && l.cat === cat);
}
// A lookup that fails (a slow file read, a dropped connection) is tried again twice, a few seconds apart, so the
// series list fills in by itself instead of waiting for the next key press.
function askLibrary(q, cat, attempt) {
  if (!jh.librarySearch) return;
  attempt = attempt || 0;
  clearTimeout(P.libTimer);
  const seq = ++P.libSeq;
  P.libWait = true;
  P.libAsk = { q, cat, at: Date.now() };
  const fail = (res) => {
    if (seq !== P.libSeq) return;
    if (attempt < 2) { P.libTimer = setTimeout(() => { if (seq === P.libSeq) askLibrary(q, cat, attempt + 1); }, 2500); return; }
    P.libWait = false;
    P.lib = { q, cat, res };
    run(undefined, true);
  };
  // No answer after 30 s (the app's own limit is 25 s): count it as a failed read, so it is asked again.
  clearTimeout(P.libGuard);
  P.libGuard = setTimeout(() => { if (seq === P.libSeq && P.libWait) fail({ rows: [], total: 0, counts: {}, error: 'The series search could not be read just now.' }); }, 30000);
  P.libTimer = setTimeout(() => {
    jh.librarySearch(q, { cat, limit: cat ? 80 : 30 }).then((r) => {
      if (seq !== P.libSeq) return;
      if (!r || r.error) { fail(r && r.error ? r : { rows: [], total: 0, counts: {}, error: 'The series search could not be read just now.' }); return; }
      P.libWait = false;
      P.lib = { q, cat, res: r };
      const sel = P.results[P.sel];
      run(sel ? sel.id : undefined, true);
    }).catch(() => fail({ rows: [], total: 0, counts: {}, error: 'The series search could not be read just now.' }));
  }, q && !attempt ? 140 : 0);
}
function libRows(q, cat) {
  const l = P.lib;
  return l && l.q === q && l.cat === cat ? l.res.rows || [] : null;
}
function loadLibInfo() {
  if (P.libInfo || !jh.libraryInfo) return;
  jh.libraryInfo().then((r) => { if (r && r.counts) { P.libInfo = r; renderFilters(); } }).catch(() => {});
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
  if (P.mode in SYM_MODES || P.mode in LIB_CAT) return [];
  return k ? P.all.filter(x => x.kind === k) : P.all.filter(x => x.kind !== 'tab' || P.tabs.tabs.length > 1);
}

// Colour tags on desks, pages and engines: picking a colour also puts the row in Favourites.
const TAGGABLE = { desk: 1, page: 1, engine: 1 };
function tagsHtml(x) {
  if (!TAGGABLE[x.kind]) return '';
  const cur = JHFavs.colorOf(P.prefs.favColors || {}, x.id), fav = (P.prefs.favorites || []).includes(x.id);
  return `<span class="tags${fav ? ' fav' : ''}" title="Colour tag. Picking one adds it to Favourites. Alt+1 to Alt+5 tag the selected row, Alt+0 clears.">` +
    JHFavs.COLORS.map((c, n) => `<button class="tag${cur === c.key ? ' on' : ''}" data-tag="${c.key}" style="--c:${c.hex}" title="${esc(c.name + (c.hint ? ', ' + c.hint.toLowerCase() : '') + (cur === c.key ? '. Click again to clear the colour.' : '. Adds it to Favourites.'))} (Alt+${n + 1})"></button>`).join('') + '</span>';
}
async function tagRow(i, color) {
  const x = P.results[i];
  if (!x || !TAGGABLE[x.kind]) return;
  const cur = JHFavs.colorOf(P.prefs.favColors || {}, x.id);
  const next = color && color !== cur ? color : '';
  const p = await jh.setFavoriteColor(x.id, next);
  if (p) P.prefs = p;
  const top = $('#list').scrollTop;
  run(x.id);
  $('#list').scrollTop = top;
}

function run(keepId, fromLib) {
  const q = $('#q').value;
  const qt = q.trim();
  const items = pool();
  const cat = LIB_CAT[P.mode] || '';
  const libMode = P.mode in LIB_CAT, libAll = P.mode === 'all' && !!qt;
  if ((libMode || libAll) && !fromLib && libWant(qt, cat)) askLibrary(qt, cat);
  const lib = libMode || libAll ? libRows(qt, cat) : null;
  let groups;
  if (P.mode in SYM_MODES) {
    // the engines' own table first (it carries smart money's verdict), then every other one the library holds
    const pool = symsOf(P.mode);
    const list = (qt ? JHSearch.searchSymbols(pool, q, 120) : pool.slice(0, 120)).map(symRow);
    const have = new Set(list.map(x => x.chart));
    const more = (lib || []).filter(r => r.cat === cat && !have.has(String(r.id).toUpperCase())).map(libRow);
    groups = [[qt ? '' : 'Biggest first', list], [list.length ? 'More from every series' : '', more]];
  } else if (libMode) {
    groups = [[qt ? '' : 'Most used first', (lib || []).map(libRow)]];
  } else if (!qt) {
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
    const found = JHSearch.search(items, q, 80), caps = q.trim() === q.trim().toUpperCase();
    let charts = P.mode === 'all' ? chartRows(q) : [];
    const typed = charts.length ? charts[0].chart : '';
    const syms = P.mode === 'all' ? JHSearch.searchSymbols(P.syms, q, 6).filter(e => e[0] !== typed).slice(0, 5).map(symRow) : [];
    // "apple" is a company, not the ticker APPLE: a word in small letters that no table lists as a ticker but that
    // names a stock or fund is not offered as a chart symbol
    if (charts.length && !caps && syms.length && !P.symMap.has(typed) && !P.symMap.has(typed.replace('.', '-'))) charts = [];
    // a ticker typed in capitals, a name the menu only matches loosely, or nothing else matching: tickers go first;
    // otherwise they follow the three best matches
    const weak = !found.length || JHSearch.scoreItem(found[0], q) < 50;
    const first = (charts.length || syms.length) && (caps || weak);
    // every series the library holds: a well-known name (US10Y, gold, SPX) leads; the rest follow the stocks
    // A standard name typed exactly (dxy, us10y, vix) leads in any case, above the pages that share its letters, and is
    // kept even when the Chart rows carry the same ticker: its row names what it is and charts its freshest source.
    const shown = new Set([typed, ...syms.map(x => x.chart)]);
    const qU = qt.replace(/\s+/g, '').toUpperCase();
    const series = (lib || []).filter(r => r.head || !shown.has(String(r.id).toUpperCase())).map(libRow);
    const exact = series.filter(x => x.head && String(x.title).split(' · ')[0].toUpperCase() === qU).slice(0, 1);
    const heads = series.filter(x => x.head && !exact.includes(x)).slice(0, 4), rest = series.filter(x => !exact.includes(x) && !heads.includes(x)).slice(0, 10);
    const own = P.mode === 'all' ? namedRows(q) : [];
    const tick = [['Your names', own], ['Chart', charts], ['Stocks and funds', syms]];
    const best = exact.length ? [['Best match', exact.concat(caps || weak ? heads : [])]] : heads.length && (caps || weak) ? [['Best match', heads]] : [];
    const after = [['Every data series', (best.length && (caps || weak) ? [] : heads).concat(rest)]];
    groups = own.length || first || (best.length && !exact.length) ? [...best, ...tick, ...after, ['', found]]
      : exact.length ? [...best, ['', found.slice(0, 3)], ...tick, ...after, ['', found.slice(3)]]
      : [['', found.slice(0, 3)], ...tick, ...after, ['', found.slice(3)]];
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
        (x.subtitle ? `<div class="s">${highlight(x.subtitle, q)}</div>` : '') + `</span>${tagsHtml(x)}<span class="badge">${esc(x.badge || KIND_LABEL[x.kind])}</span></div>`;
    }
  }
  const waiting = (libMode || libAll) && P.libWait;
  const libErr = lib === null ? '' : (P.lib && P.lib.res && P.lib.res.error) || '';
  if (waiting) h += `<div class="libwait">Searching every data series…</div>`;
  else if (libErr && (libMode || libAll)) h += `<div class="libwait">${esc(libErr)}</div>`;
  $('#list').innerHTML = h || (waiting ? '' : `<div class="empty">Nothing matches “${esc(q)}”. Try fewer letters, or another filter.</div>`);
  const libTotal = P.lib && P.lib.q === qt && P.lib.cat === cat ? P.lib.res.total || 0 : 0;
  const total = libMode ? Math.max(libTotal, P.mode in SYM_MODES ? symsOf(P.mode).length : 0)
    : libAll ? items.length + P.syms.length + libTotal : P.mode in SYM_MODES ? symsOf(P.mode).length : items.length;
  $('#count').textContent = qt ? `${P.results.length} of ${total.toLocaleString()}` : libMode ? `${total.toLocaleString()} series` : `${total} ${P.mode === 'all' ? 'items' : ''}`.trim();
  if (fromLib) renderFilters();
  const keep = keepId ? P.results.findIndex(x => x.id === keepId) : -1;
  P.sel = keep >= 0 ? keep : 0;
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
  const on = P.mode === 'symbols' ? '' : P.mode;
  // a library chip shows how many series match the words typed (or the category's size when nothing is typed)
  const qt = $('#q').value.trim();
  const lc = P.lib && P.lib.q === qt && qt ? P.lib.res.counts || {} : null;
  const libN = (m) => { const c = LIB_CAT[m]; const n = lc ? lc[c] || 0 : P.libInfo && P.libInfo.counts ? P.libInfo.counts[c] : null; return n == null ? (m in SYM_MODES ? symsOf(m).length : '') : fmtN(Math.max(n, lc ? 0 : m in SYM_MODES ? symsOf(m).length : 0)); };
  const html = MODES.map(([m, label]) => {
    const v = m === 'all' ? '' : m in LIB_CAT ? libN(m) : counts[KIND_OF_MODE[m]] || 0;
    const n = v === '' ? '' : `<span class="n">${v}</span>`;
    return `<button data-m="${m}" class="${m === on ? 'on' : ''}">${label}${n}</button>`;
  }).join('');
  // Redraw only when a chip or count changed, so a chip under the pointer is not swapped out while it is being clicked.
  if (html !== P.filtersHtml) { P.filtersHtml = html; $('#filters').innerHTML = html; }
}

function choose(i, newTab) {
  const x = P.results[i];
  if (!x) return;
  if (x.kind === 'action') { jh.closePalette(); x.run(); return; }
  if (x.kind === 'tab') { jh.activateTab(x.tabId); return; }
  if (x.kind === 'sym') { if (newTab) jh.showChart(x.chart); else jh.newChart(x.chart); return; }
  if (x.kind === 'series') { jh.openSeries(x.series, newTab ? 'show' : 'new'); return; }
  if (x.kind === 'dataset') { jh.openDataset(x.series); return; }
  if (x.kind === 'chart') { if (x.how === 'show' && !newTab) jh.showChart(x.chart); else jh.newChart(x.chart); return; }
  jh.open(x.item, { newTab: !!newTab });
}

function setMode(m) { P.mode = m; renderFilters(); run(); $('#q').focus(); }
function onInput() { run(); if (P.mode === 'all' || P.mode in LIB_CAT) renderFilters(); }

$('#q').addEventListener('input', onInput);
document.addEventListener('keydown', (e) => {
  if (e.key === 'Escape') { e.preventDefault(); jh.closePalette(); return; }
  if (e.key === 'ArrowDown') { e.preventDefault(); P.sel = Math.min(P.sel + 1, P.results.length - 1); paintSel(); return; }
  if (e.key === 'ArrowUp') { e.preventDefault(); P.sel = Math.max(P.sel - 1, 0); paintSel(); return; }
  if (e.key === 'PageDown') { e.preventDefault(); P.sel = Math.min(P.sel + 10, P.results.length - 1); paintSel(); return; }
  if (e.key === 'PageUp') { e.preventDefault(); P.sel = Math.max(P.sel - 10, 0); paintSel(); return; }
  if (e.altKey && /^[0-5]$/.test(e.key)) { e.preventDefault(); tagRow(P.sel, e.key === '0' ? '' : JHFavs.KEYS[Number(e.key) - 1]); return; }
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
  const tg = e.target.closest('.tag[data-tag]');
  if (tg) { const rr = tg.closest('.row'); if (rr) tagRow(Number(rr.dataset.i), tg.dataset.tag); return; }
  const r = e.target.closest('.row');
  if (r) choose(Number(r.dataset.i), e.ctrlKey || e.metaKey || e.shiftKey);
});
document.addEventListener('auxclick', (e) => { if (e.target.closest('.tag')) return; const r = e.target.closest('.row'); if (r && e.button === 1) choose(Number(r.dataset.i), true); });

jh.onPaletteOpen((o) => {
  P.prefs = o.prefs || {};
  P.tabs = o.tabs || { tabs: [] };
  P.all = build(o.index, P.tabs);
  P.mode = o.mode || 'all';
  if (typeof JHNames !== 'undefined' && jh.names) jh.names().then((d) => { if (d && JHNames.take(d)) run(); }).catch(() => {});   // the names he gave
  loadSymbols();
  loadLibInfo();
  $('#q').value = o.query || '';
  renderFilters();
  run();
  $('#q').focus();
  $('#q').select();
});
jh.onPrefs((p) => { P.prefs = p; });
