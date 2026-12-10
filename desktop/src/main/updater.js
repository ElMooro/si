'use strict';
// Updates of the app itself. The feed is s3://justhodl-dashboard-live/data/desktop/ (latest.yml + installer),
// written by .github/workflows/build-desktop.yml. A new version downloads quietly and installs when the app closes,
// or at once when "Restart to update" is pressed.
const { app } = require('electron');
const { UPDATE_CHECK_MS } = require('./config');

function startUpdater({ onStatus, log }) {
  const status = (s) => { try { onStatus(s); } catch (e) { /* ignore */ } };
  if (!app.isPackaged || process.env.JH_NO_UPDATES === '1') {
    status({ state: 'off', version: app.getVersion() });
    return { check: () => {}, install: () => {} };
  }
  let autoUpdater;
  try { ({ autoUpdater } = require('electron-updater')); } catch (e) {
    status({ state: 'off', version: app.getVersion(), error: 'updater missing' });
    return { check: () => {}, install: () => {} };
  }
  autoUpdater.autoDownload = true;
  autoUpdater.autoInstallOnAppQuit = true;
  autoUpdater.allowDowngrade = false;
  autoUpdater.logger = { info: log, warn: log, error: log, debug: () => {} };

  autoUpdater.on('checking-for-update', () => status({ state: 'checking' }));
  autoUpdater.on('update-not-available', () => status({ state: 'current', version: app.getVersion() }));
  autoUpdater.on('update-available', (i) => status({ state: 'downloading', next: i.version, percent: 0 }));
  autoUpdater.on('download-progress', (p) => status({ state: 'downloading', percent: Math.round(p.percent || 0) }));
  autoUpdater.on('update-downloaded', (i) => status({ state: 'ready', next: i.version }));
  autoUpdater.on('error', (e) => status({ state: 'error', error: String((e && e.message) || e).slice(0, 200) }));

  const check = () => autoUpdater.checkForUpdates().catch(e => status({ state: 'error', error: String(e.message || e).slice(0, 200) }));
  setTimeout(check, 8000);
  setInterval(check, UPDATE_CHECK_MS);
  return {
    check,
    install: () => { setImmediate(() => autoUpdater.quitAndInstall(false, true)); },
  };
}

module.exports = { startUpdater };
