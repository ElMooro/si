'use strict';
const test = require('node:test');
const assert = require('node:assert');
const { shouldInstall, dueForCheck } = require('../src/main/updater');
const { SiteUpdates, pagePath, changedPaths, pageChanged } = require('../src/main/siteupdates');

const O = 'https://justhodl.ai';

test('a downloaded app update installs once the app is left alone, minimised, never mid-use', () => {
  assert.strictEqual(shouldInstall({ ready: false, idleS: 999, minimized: true, thresholdS: 120 }), false);
  assert.strictEqual(shouldInstall({ ready: true, idleS: 30, minimized: false, thresholdS: 120 }), false);
  assert.strictEqual(shouldInstall({ ready: true, idleS: 120, minimized: false, thresholdS: 120 }), true);
  assert.strictEqual(shouldInstall({ ready: true, idleS: 5, minimized: true, thresholdS: 120 }), true);
  assert.strictEqual(shouldInstall({ ready: true, idleS: NaN, minimized: false, thresholdS: 120 }), false);
  assert.strictEqual(shouldInstall({ ready: true, idleS: 999, minimized: true, thresholdS: 120, busy: true }), false);
  assert.strictEqual(shouldInstall({ ready: true, idleS: 0, minimized: false, thresholdS: 0 }), true);
});

test('focus and unlock look again at most once a minute', () => {
  assert.strictEqual(dueForCheck(0, 1000), true);
  assert.strictEqual(dueForCheck(1000, 30000), false);
  assert.strictEqual(dueForCheck(1000, 61001), true);
});

test('page paths match the deploy file list', () => {
  assert.strictEqual(pagePath(O + '/chart.html#s=NVDA&tf=1d', O), 'chart.html');
  assert.strictEqual(pagePath(O + '/', O), 'index.html');
  assert.strictEqual(pagePath(O + '/crypto/', O), 'crypto/index.html');
  assert.strictEqual(pagePath(O + '/unemployment?x=1', O), 'unemployment.html');
  assert.strictEqual(pagePath('https://other.site/chart.html', O), null);
  assert.strictEqual(pagePath('not a url', O), null);
  const changed = changedPaths({ 'a.html': '1', 'b.html': '2', 'crypto/index.html': '3' }, { 'a.html': '1', 'b.html': '9', 'crypto/index.html': '4', 'new.html': '5' });
  assert.deepStrictEqual([...changed].sort(), ['b.html', 'crypto/index.html', 'new.html']);
  assert.strictEqual(pageChanged('crypto.html', changed, { 'crypto/index.html': '4' }), true);
  assert.strictEqual(pageChanged('a.html', changed, {}), false);
});

function rig({ idle = 0, away = false } = {}) {
  const tabs = [
    { id: 'chart', url: O + '/chart.html#s=SPY', visible: true },
    { id: 't1', url: O + '/unemployment.html', visible: false },
    { id: 't2', url: O + '/crisis-score.html', visible: false },
  ];
  const reloaded = [];
  let manifest = { commit_sha: 'aaa', files_sha256: { 'chart.html': 'c1', 'unemployment.html': 'u1', 'crisis-score.html': 'k1', 'x.js': 'j1' } };
  let etag = 'e1';
  const calls = [];
  const fetch = async (url, init) => {
    calls.push(init.headers['If-None-Match'] || null);
    if (init.headers['If-None-Match'] === etag) return { status: 304, ok: false };
    return { status: 200, ok: true, headers: { get: (k) => (k === 'etag' ? etag : null) }, json: async () => manifest };
  };
  const s = new SiteUpdates({ fetch, url: O + '/build-manifest.json', origin: O, intervalMs: 1e9, idleS: 60,
    tabs: () => tabs, reload: (id) => reloaded.push(id), idleSeconds: () => idle, windowAway: () => away });
  return { s, tabs, reloaded, calls, setIdle: (v) => { idle = v; }, deploy: (files) => { manifest = { commit_sha: 'bbb', files_sha256: { ...manifest.files_sha256, ...files } }; etag = 'e2'; } };
}

test('a site deploy reloads changed pages in the background at once and the page in front when left alone', async () => {
  const r = rig({ idle: 3 });
  await r.s.check();                       // first look: the version the tabs loaded
  assert.strictEqual(r.s.state().commit, 'aaa');
  assert.deepStrictEqual(r.reloaded, []);
  await r.s.check();                       // unchanged site: 304 with the saved tag
  assert.deepStrictEqual(r.calls, [null, 'e1']);
  r.deploy({ 'chart.html': 'c2', 'unemployment.html': 'u2' });
  await r.s.check();
  assert.deepStrictEqual(r.reloaded, ['t1']);          // background tab reloads, crisis-score did not change
  assert.deepStrictEqual(r.s.state().waiting, [{ id: 'chart', path: 'chart.html' }]);
  assert.strictEqual(r.s.state().lastChange.pages, 2);
  r.s.apply();
  assert.deepStrictEqual(r.reloaded, ['t1']);          // still in use: the chart waits
  r.setIdle(61);
  r.s.apply();
  assert.deepStrictEqual(r.reloaded, ['t1', 'chart']);
  assert.strictEqual(r.s.state().waiting.length, 0);
  assert.strictEqual(r.s.state().reloads, 2);
});

test('a minimised window reloads the page in front too; a tab that moved on is not reloaded', async () => {
  const r = rig({ idle: 0, away: true });
  await r.s.check();
  r.tabs[1].url = O + '/other.html';
  r.deploy({ 'chart.html': 'c2', 'unemployment.html': 'u2' });
  await r.s.check();
  assert.deepStrictEqual(r.reloaded, ['chart']);
});

test('a failed look keeps the last version and says why', async () => {
  const s = new SiteUpdates({ fetch: async () => ({ status: 503, ok: false }), url: 'x', origin: O, intervalMs: 1e9, idleS: 60,
    tabs: () => [], reload: () => {}, idleSeconds: () => 0 });
  const st = await s.check();
  assert.match(st.error, /503/);
  assert.strictEqual(st.commit, null);
});
