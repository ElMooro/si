'use strict';
// Everything the app needs to know about where things live. Change here, nowhere else.

// Tests only: JH_E2E=1 with JH_SITE=http://127.0.0.1:port points the app at a local copy of the site.
const TEST_SITE = process.env.JH_E2E === '1' && /^http:\/\/127\.0\.0\.1:\d+$/.test(process.env.JH_SITE || '') ? process.env.JH_SITE : null;
const SITE = TEST_SITE || 'https://justhodl.ai';

// The app's menu and search index (built by desktop/scripts/build-index.mjs, uploaded by CI).
// Read from S3 first (no edge cache), then through the site; the last good copy is kept on disk.
const S3_BASE = 'https://justhodl-dashboard-live.s3.us-east-1.amazonaws.com/data/desktop';
const INDEX_URLS = [`${S3_BASE}/app-index.json`, `${SITE}/data/desktop/app-index.json`];
// Engine documents the app reads itself (market strip, Watch, release reminders): S3 first, then the site.
const S3_ROOT = 'https://justhodl-dashboard-live.s3.us-east-1.amazonaws.com';
const dataUrls = (p) => (TEST_SITE ? [`${SITE}/${p}`] : [`${S3_ROOT}/${p}`, `${SITE}/${p}`]);

// The site's data proxy: live quotes and daily bars for background price alerts. Tests may point it at a local stand-in.
const TEST_PROXY = process.env.JH_E2E === '1' && /^http:\/\/127\.0\.0\.1:\d+$/.test(process.env.JH_PROXY || '') ? process.env.JH_PROXY : null;
const PROXY = TEST_PROXY || 'https://justhodl-data-proxy.raafouis.workers.dev';

// Hosts that stay inside the app. Everything else opens in the default browser.
const APP_HOSTS = [
  'justhodl.ai', '.justhodl.ai',
  'justhodl-data-proxy.raafouis.workers.dev',
  ...(TEST_SITE ? ['127.0.0.1'] : []),
];
// Sign-in providers: allowed inside the app so the login lands back on justhodl.ai.
const AUTH_HOSTS = [
  '.supabase.co',
  'accounts.google.com', 'consent.google.com', 'accounts.youtube.com', 'myaccount.google.com',
  'www.facebook.com', 'facebook.com', 'm.facebook.com',
];

const LAYOUT = { topbar: 44, statusbar: 26, sidebar: 264, sidebarCollapsed: 56 };

const INDEX_REFRESH_MS = 30 * 60 * 1000;
const UPDATE_CHECK_MS = 30 * 60 * 1000; // installed apps look for a new version every 30 minutes (and 8 s after start)

module.exports = { SITE, S3_BASE, INDEX_URLS, dataUrls, PROXY, APP_HOSTS, AUTH_HOSTS, LAYOUT, INDEX_REFRESH_MS, UPDATE_CHECK_MS };
