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

// X (Khalid, 2026-12-24: "view and post charts on x"): opens in a tab of the app, in a session of its own (partition persist:x),
// so X never sees the site's cookies and the site never sees X's.
const X_HOSTS = ['x.com', '.x.com', 'twitter.com', '.twitter.com'];
// Sign-in windows X itself opens ("Continue with Google / Apple"). They stay in X's session.
const X_AUTH_HOSTS = ['accounts.google.com', 'appleid.apple.com'];

// Where the site's pages keep a sign-in (auth-config.js; the project's name is public by design).
const SESSION_KEY = 'sb-bdmjenqcyvzouusfcgow-auth-token';

const LAYOUT = { topbar: 44, statusbar: 26, sidebar: 264, sidebarCollapsed: 56, rightbar: 46 };

// 2026-12-14: faster looks so changes reach the app soon after they're published (each look is one small file).
const INDEX_REFRESH_MS = 10 * 60 * 1000;
const UPDATE_CHECK_MS = 5 * 60 * 1000; // installed apps look for a new version every 5 minutes (and 8 s after start)
// A downloaded app update installs by itself once mouse and keys have been still this long (or the window is minimised).
const envSeconds = (name, dflt, min) => { const n = Number(process.env[name]); return Number.isFinite(n) && n >= min ? n : dflt; };
const UPDATE_IDLE_S = envSeconds('JH_UPDATE_IDLE_S', 120, 0);
// Site changes: the deploy's file list (one hash per file) is read every 3 minutes; open pages that changed reload,
// background tabs at once and the tab in front once mouse and keys have been still this long.
const SITE_MANIFEST_URL = `${SITE}/build-manifest.json`;
const SITE_CHECK_MS = envSeconds('JH_SITE_CHECK_S', 180, 5) * 1000;
const SITE_IDLE_S = envSeconds('JH_SITE_IDLE_S', 60, 0);

module.exports = { SITE, SESSION_KEY, S3_BASE, INDEX_URLS, S3_ROOT, dataUrls, PROXY, APP_HOSTS, AUTH_HOSTS, X_HOSTS, X_AUTH_HOSTS, LAYOUT, INDEX_REFRESH_MS, UPDATE_CHECK_MS, UPDATE_IDLE_S, SITE_MANIFEST_URL, SITE_CHECK_MS, SITE_IDLE_S };
