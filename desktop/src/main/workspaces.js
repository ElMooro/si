'use strict';
// Saved workspaces: a named set of open tabs (the main chart's address plus every other tab), to bring back later.
const MAX = 20;

function cleanName(name) {
  return String(name || '').replace(/\s+/g, ' ').trim().slice(0, 40);
}

// tabsState: Tabs.state(); classify: links.classify. Only addresses the app opens itself are kept.
function fromTabs(name, tabsState, classify, now = Date.now()) {
  const n = cleanName(name);
  if (!n) return null;
  const tabs = (tabsState && tabsState.tabs) || [];
  const main = tabs.find(t => t.pinned);
  const rest = tabs.filter(t => !t.pinned && !t.failed && classify(t.url) === 'app');
  const ai = rest.findIndex(t => t.id === tabsState.active);
  return { name: n, chart: main && classify(main.url) === 'app' ? main.url : '', urls: rest.map(t => t.url).slice(0, 12), active: ai, saved: new Date(now).toISOString() };
}

// Saving under a name that exists replaces it (and moves it to the top).
function save(list, ws) {
  if (!ws) return list || [];
  const key = ws.name.toLowerCase();
  return [ws, ...(list || []).filter(w => w && w.name.toLowerCase() !== key)].slice(0, MAX);
}
function remove(list, name) {
  const key = cleanName(name).toLowerCase();
  return (list || []).filter(w => w && w.name.toLowerCase() !== key);
}
function find(list, name) {
  const key = cleanName(name).toLowerCase();
  return (list || []).find(w => w && w.name.toLowerCase() === key) || null;
}
// A name for "save as new" that does not clash: "Workspace 3".
function nextName(list, base = 'Workspace') {
  for (let i = 1; i < 999; i++) { const n = `${base} ${i}`; if (!find(list, n)) return n; }
  return base;
}
function valid(list, classify) {
  return (Array.isArray(list) ? list : []).filter(w => w && typeof w.name === 'string' && cleanName(w.name) && Array.isArray(w.urls))
    .map(w => ({ ...w, name: cleanName(w.name), urls: w.urls.filter(u => typeof u === 'string' && classify(u) === 'app').slice(0, 12), chart: typeof w.chart === 'string' && classify(w.chart) === 'app' ? w.chart : '' }));
}

module.exports = { MAX, cleanName, fromTabs, save, remove, find, nextName, valid };
