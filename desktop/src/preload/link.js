'use strict';
// Bridge for the small "Allow this computer" window only.
const { contextBridge, ipcRenderer } = require('electron');
contextBridge.exposeInMainWorld('jhLink', {
  onState: (fn) => ipcRenderer.on('link:state', (_e, s) => fn(s)),
  ready: () => ipcRenderer.send('link:ready'),
  close: () => ipcRenderer.send('link:close'),
  sendCode: () => ipcRenderer.invoke('link:sendCode'),
  useCode: (code) => ipcRenderer.invoke('link:useCode', String(code || '')),
});
