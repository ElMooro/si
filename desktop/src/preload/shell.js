'use strict';
// Bridge for the app's own screens (top bar, sidebar, status bar, search palette). Not loaded into site pages.
const { contextBridge, ipcRenderer } = require('electron');

const listen = (channel) => (fn) => {
  const h = (_e, payload) => fn(payload);
  ipcRenderer.on(channel, h);
  return () => ipcRenderer.removeListener(channel, h);
};

contextBridge.exposeInMainWorld('jh', {
  init: () => ipcRenderer.invoke('app:init'),
  open: (item, opts) => ipcRenderer.send('nav:open', item, opts || {}),
  activateTab: (id) => ipcRenderer.send('tab:activate', id),
  closeTab: (id) => ipcRenderer.send('tab:close', id),
  moveTab: (id, to) => ipcRenderer.send('tab:move', id, to),
  tabMenu: (id) => ipcRenderer.send('tab:menu', id),
  back: () => ipcRenderer.send('nav:back'),
  forward: () => ipcRenderer.send('nav:forward'),
  reload: () => ipcRenderer.send('nav:reload'),
  home: () => ipcRenderer.send('nav:home'),
  setSidebar: (collapsed) => ipcRenderer.send('ui:sidebar', collapsed),
  setSection: (id, collapsed) => ipcRenderer.send('ui:section', id, collapsed),
  toggleFavorite: (id) => ipcRenderer.invoke('fav:toggle', id),
  setFavoriteColor: (id, color) => ipcRenderer.invoke('fav:color', id, color),
  removeFavorite: (id) => ipcRenderer.invoke('fav:remove', id),
  moveFavorite: (id, how) => ipcRenderer.invoke('fav:move', id, how),
  setFavoriteFilter: (v) => ipcRenderer.invoke('fav:filter', v),
  setDeskOpens: (v) => ipcRenderer.send('pref:deskOpens', v),
  openPalette: (mode, q) => ipcRenderer.send('palette:open', mode, q),
  closePalette: () => ipcRenderer.send('palette:close'),
  installUpdate: () => ipcRenderer.send('update:install'),
  checkUpdate: () => ipcRenderer.send('update:check'),
  refreshIndex: () => ipcRenderer.send('index:refresh'),
  appMenu: () => ipcRenderer.send('app:menu'),
  newChart: (symbol) => ipcRenderer.send('chart:new', symbol || ''),
  showChart: (symbol) => ipcRenderer.send('chart:show', symbol || ''),
  chartLayout: (n) => ipcRenderer.send('chart:layout', n),
  chartMenu: () => ipcRenderer.send('chart:menu'),
  refreshWatch: () => ipcRenderer.send('watch:refresh'),
  alertsMenu: () => ipcRenderer.send('watch:alerts'),
  saveWorkspace: (name) => ipcRenderer.send('ws:save', name || ''),
  openWorkspace: (name) => ipcRenderer.send('ws:open', name),
  removeWorkspace: (name) => ipcRenderer.send('ws:remove', name),
  askWorkspace: () => ipcRenderer.send('ws:ask'),
  addAlert: (a) => ipcRenderer.send('pa:add', a),
  removeAlert: (id) => ipcRenderer.send('pa:remove', id),
  clearAlerts: () => ipcRenderer.send('pa:clear'),
  checkAlerts: () => ipcRenderer.send('pa:check'),
  askAlert: (sym) => ipcRenderer.send('pa:ask', sym || ''),
  onAlerts: listen('alerts'),
  onPaAsk: listen('pa:ask'),
  refreshBrief: () => ipcRenderer.send('brief:refresh'),
  onBrief: listen('brief'),
  onWatch: listen('watch'),
  onTape: listen('tape'),
  onWsAsk: listen('ws:ask'),
  onTabs: listen('tabs'),
  onIndex: listen('index'),
  onPrefs: listen('prefs'),
  onUpdate: listen('update'),
  onPalette: listen('palette'),
  onPaletteOpen: listen('palette:open'),
});
