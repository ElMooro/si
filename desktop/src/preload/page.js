'use strict';
// Loaded into justhodl.ai pages inside the app. Lets a page know it runs in the desktop app,
// show a desktop notification, open a page/desk or a new chart tab in the app, or read and set its page favourites. Nothing else is exposed.
const { contextBridge, ipcRenderer } = require('electron');

function onSite() {
  try {
    const h = location.hostname;
    return location.protocol === 'https:' && (h === 'justhodl.ai' || h.endsWith('.justhodl.ai'));
  } catch (e) { return false; }
}

if (onSite()) {
  // A page with no sign-in kept on this computer: the app fetches one when the computer is allowed (src/main/link.js).
  try { if (location.hostname === 'justhodl.ai' && window.top === window && !Object.keys(localStorage).some((k) => /^sb-[a-z0-9]+-auth-token$/.test(k))) ipcRenderer.send('page:nosession'); } catch (e) { /* storage refused */ }
  contextBridge.exposeInMainWorld('jhDesktop', {
    isDesktop: true,
    // Khalid 2026-12-25: no sign-in in this app. A page that needs the owner asks the app, which shows how this computer is allowed.
    link: () => ipcRenderer.send('page:link'),
    noSession: () => ipcRenderer.send('page:nosession'),
    notify: (title, body) => ipcRenderer.send('page:notify', String(title || ''), String(body || '')),
    openDesk: (key, newTab) => ipcRenderer.send('page:open', { desk: String(key), newTab: !!newTab }),
    openPage: (path, newTab) => ipcRenderer.send('page:open', { path: String(path), newTab: !!newTab }),
    openChart: (symbol, background) => ipcRenderer.send('page:open', { chart: String(symbol || ''), background: !!background }),
    // Khalid 2026-12-16: GO opens full screen; while it is open the page asks for the whole app window.
    fullView: (on) => ipcRenderer.send('page:full', !!on),
    // Khalid 2026-12-15: GO stars and colour-tags commands; they land in the app's own Favourites with the same colours.
    // Only page favourites are shared, and only a plain site path can be written.
    favorites: () => ipcRenderer.invoke('page:favs'),
    setFavorite: (path, color) => ipcRenderer.invoke('page:fav', String(path || ''), color == null ? null : String(color)),
    // Khalid 2026-12-19: the order he drags the left bar / side drawer icons into, shared with the site's account copy.
    iconOrder: () => ipcRenderer.invoke('page:iconOrder'),
    names: () => ipcRenderer.invoke('page:names'),
    setNames: (o) => ipcRenderer.invoke('page:setNames', o && typeof o === 'object' ? JSON.parse(JSON.stringify(o)) : null),
    watchIcons: () => ipcRenderer.invoke('page:watchIcons'),
    setWatchIcons: (o) => ipcRenderer.invoke('page:setWatchIcons', o && typeof o === 'object' ? JSON.parse(JSON.stringify(o)) : null),
    // Khalid 2026-12-27: the Brain page writes a YouTube video out; the app reads it on his own connection (src/main/videos.js).
    video: {
      read: (id, opt) => ipcRenderer.invoke('page:video', String(id || ''), { listen: !(opt && opt.listen === false) }),
      stop: (id) => ipcRenderer.send('page:video:stop', String(id || '')),
      state: () => ipcRenderer.invoke('page:videos'),
      look: () => ipcRenderer.send('page:videos:look'),
      // the channels and playlists with a name -> {stage:'found', matches} or {stage:'refused', why}
      find: (q) => ipcRenderer.invoke('page:videos:find', String(q || '').slice(0, 100)),
      // Khalid 2026-12-28: his YouTube playlists; Google's page opens in his own browser (src/main/youtube.js)
      connect: (fn) => { const h = (_e, t) => { try { fn(t); } catch (x) { /* the page's own fault */ } }; ipcRenderer.on('page:youtube:at', h); return ipcRenderer.invoke('page:youtube').finally(() => ipcRenderer.removeListener('page:youtube:at', h)); },
      on: (fn) => { const h = (_e, at) => { try { fn(at); } catch (x) { /* the page's own fault */ } }; ipcRenderer.on('page:video:at', h); return () => ipcRenderer.removeListener('page:video:at', h); },
    },
    // Khalid 2026-12-27: the coding AI practises on this computer (src/main/coding.js); the page shows what it does and holds the switch.
    coding: {
      state: () => ipcRenderer.invoke('page:coding'),
      set: (x) => ipcRenderer.invoke('page:coding:set', { ...(typeof x.on === 'boolean' ? { on: x.on } : {}), ...(typeof x.gentle === 'boolean' ? { gentle: x.gentle } : {}) }),
      on: (fn) => { const h = (_e, s) => { try { fn(s); } catch (x) { /* the page's own fault */ } }; ipcRenderer.on('page:coding:at', h); return () => ipcRenderer.removeListener('page:coding:at', h); },
    },
    // Khalid 2026-12-27: his personal assistant answers on this computer (src/main/assistant/); assistant.html shows it.
    assistant: {
      ...Object.fromEntries(['state', 'stop', 'bring', 'stopBring', 'test'].map((k) => [k, () => ipcRenderer.invoke('page:assistant:' + k)])),
      ask: (x) => ipcRenderer.invoke('page:assistant:ask', { q: String((x || {}).q || '').slice(0, 1500), mode: String((x || {}).mode || ''), chat: String((x || {}).chat || '') }),
      ...Object.fromEntries(['chat', 'drop', 'project', 'unwish'].map((k) => [k, (i) => ipcRenderer.invoke('page:assistant:' + k, String(i || ''))])),
      thumb: (x) => ipcRenderer.invoke('page:assistant:thumb', { chat: String(x.chat || ''), n: Number(x.n) || 0, good: !!x.good, note: String(x.note || '').slice(0, 500) }),
      practice: (on) => ipcRenderer.invoke('page:assistant:practice', !!on),
      projectDo: (i, what) => ipcRenderer.invoke('page:assistant:projectDo', String(i || ''), String(what || '')),
      on: (fn) => { const h = (_e, s) => { try { fn(s); } catch (x) { /* the page's own fault */ } }; ipcRenderer.on('page:assistant:at', h); return () => ipcRenderer.removeListener('page:assistant:at', h); },
    },
    setIconOrder: (o) => ipcRenderer.invoke('page:setIconOrder', o && typeof o === 'object' ? { order: Array.isArray(o.order) ? o.order.slice(0, 80).map(String) : [], ts: Number(o.ts) || 0 } : null),
  });
}
