'use strict';
// Updates of the app itself. The feed is s3://justhodl-dashboard-live/data/desktop/ (latest.yml + installer),
// written by .github/workflows/build-desktop.yml.
// 2026-12-14 (Khalid: "Make sure updates load on the app automatically as soon as an update is available"):
// the app looks every 5 minutes (and when the computer wakes, unlocks or the window comes back), downloads a new
// version at once, and installs it by itself the moment you step away (no mouse or keys for 2 minutes, the window
// minimised, or the screen locked). It starts again on its own with the same tabs and chart. "Restart now" in the
// bottom bar does it at once, and closing the app installs it too.
const { app, powerMonitor } = require('electron');
const { UPDATE_CHECK_MS, UPDATE_IDLE_S } = require('./config');

// Pure rule, unit-tested: install a downloaded update now?
function shouldInstall({ ready, idleS, minimized, thresholdS, busy }) {
  if (!ready || busy) return false;
  if (minimized) return true;
  return Number.isFinite(idleS) && idleS >= thresholdS;
}

// Pure rule, unit-tested: is it time for another look? (focus and unlock look again, but not more than once a minute)
function dueForCheck(lastCheckMs, nowMs, minGapMs = 60 * 1000) {
  return !lastCheckMs || nowMs - lastCheckMs >= minGapMs;
}

function startUpdater({ onStatus, log, isMinimized = () => false, isBusy = () => false, beforeInstall = () => {} }) {
  const status = (s) => { try { onStatus(s); } catch (e) { /* ignore */ } };
  const off = { check: () => {}, install: () => {}, nudge: () => {}, tryInstall: () => {} };
  if (!app.isPackaged || process.env.JH_NO_UPDATES === '1') {
    status({ state: 'off', version: app.getVersion() });
    return off;
  }
  let autoUpdater;
  try { ({ autoUpdater } = require('electron-updater')); } catch (e) {
    status({ state: 'off', version: app.getVersion(), error: 'updater missing' });
    return off;
  }
  autoUpdater.autoDownload = true;
  autoUpdater.autoInstallOnAppQuit = true;
  autoUpdater.allowDowngrade = false;
  autoUpdater.logger = { info: log, warn: log, error: log, debug: () => {} };

  let ready = null;          // version downloaded and waiting
  let installing = false;
  let lastCheck = 0;
  const thresholdS = UPDATE_IDLE_S;

  autoUpdater.on('checking-for-update', () => status({ state: ready ? 'ready' : 'checking' }));
  autoUpdater.on('update-not-available', () => status({ state: ready ? 'ready' : 'current', version: app.getVersion() }));
  autoUpdater.on('update-available', (i) => status({ state: 'downloading', next: i.version, percent: 0 }));
  autoUpdater.on('download-progress', (p) => status({ state: 'downloading', percent: Math.round(p.percent || 0) }));
  autoUpdater.on('update-downloaded', (i) => {
    ready = i.version;
    log(`update ${i.version} downloaded; installs when the app is left alone for ${thresholdS} s, minimised or locked`);
    status({ state: 'ready', next: i.version, auto: true, idleS: thresholdS });
    tryInstall();
  });
  autoUpdater.on('error', (e) => status({ state: ready ? 'ready' : 'error', error: String((e && e.message) || e).slice(0, 200) }));

  const check = () => {
    if (installing) return Promise.resolve();
    lastCheck = Date.now();
    return autoUpdater.checkForUpdates().catch(e => status({ state: ready ? 'ready' : 'error', error: String(e.message || e).slice(0, 200) }));
  };
  const nudge = () => { if (!ready && dueForCheck(lastCheck, Date.now())) check(); };

  const install = (why) => {
    if (installing || !ready) return;
    installing = true;
    log(`installing update ${ready} (${why || 'asked'})`);
    status({ state: 'installing', next: ready });
    try { beforeInstall(); } catch (e) { log('before install: ' + e.message); }
    // silent install, then start the app again
    setImmediate(() => autoUpdater.quitAndInstall(true, true));
  };

  function idleSeconds() {
    try { return powerMonitor.getSystemIdleTime(); } catch (e) { return NaN; }
  }
  function tryInstall() {
    if (!ready || installing) return;
    let minimized = false, busy = false;
    try { minimized = !!isMinimized(); } catch (e) { /* ignore */ }
    try { busy = !!isBusy(); } catch (e) { /* ignore */ }
    if (shouldInstall({ ready: !!ready, idleS: idleSeconds(), minimized, thresholdS, busy })) install(minimized ? 'window minimised' : 'left alone');
  }

  setTimeout(check, 8000);
  setInterval(check, UPDATE_CHECK_MS);
  setInterval(tryInstall, 15 * 1000);
  try {
    powerMonitor.on('resume', () => setTimeout(check, 5000));
    powerMonitor.on('unlock-screen', nudge);
    powerMonitor.on('lock-screen', () => { if (ready) install('screen locked'); });
  } catch (e) { /* not on this system */ }
  return { check, nudge, install: () => install('Restart now'), tryInstall };
}

module.exports = { startUpdater, shouldInstall, dueForCheck };
