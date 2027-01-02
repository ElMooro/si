'use strict';
// Pure URL rules (unit-tested): what stays in the app, what goes to the browser.
const { SITE, APP_HOSTS, AUTH_HOSTS, X_HOSTS, X_AUTH_HOSTS } = require('./config');

function hostMatches(host, list) {
  host = String(host || '').toLowerCase();
  return list.some(h => (h.startsWith('.') ? host.endsWith(h) || host === h.slice(1) : host === h));
}

// 'app' | 'auth' | 'x' | 'external' | 'blocked'
function classify(url) {
  let u;
  try { u = new URL(url); } catch (e) { return 'blocked'; }
  if (u.protocol === 'about:' || u.protocol === 'data:' || u.protocol === 'blob:') return 'app';
  if (u.protocol === 'file:') return 'app';
  if (u.protocol === 'mailto:' || u.protocol === 'tel:') return 'external';
  if (u.protocol !== 'https:' && u.protocol !== 'http:') return 'blocked';
  if (hostMatches(u.hostname, APP_HOSTS)) return 'app';
  if (hostMatches(u.hostname, AUTH_HOSTS)) return 'auth';
  if (u.protocol === 'https:' && !u.port && !u.username && hostMatches(u.hostname, X_HOSTS)) return 'x';
  return 'external';
}

// Where an address goes when a page asks for it. fromX: the asking tab is X's own. how: 'here' (the same tab) or 'window' (a new one).
// Answers 'stay' | 'tab' (a new tab of the app) | 'popup' (X's sign-in window) | 'browser' | 'link' (never a sign-in page: the app asks for this computer) | 'deny'.
// X's tab holds other people's posts, so only X stays in it: every other link, the site's own included, goes to the browser.
function decide(fromX, url, how) {
  const kind = classify(url);
  if (fromX) {
    if (kind === 'x') return how === 'window' ? 'tab' : 'stay';
    if (kind === 'external' || kind === 'auth' || kind === 'app') {
      let u; try { u = new URL(url); } catch (e) { return 'deny'; }
      if (how === 'window' && url === 'about:blank') return 'popup'; // X opens the sign-in window empty, then sends it on
      if (u.protocol === 'https:' && hostMatches(u.hostname, X_AUTH_HOSTS)) return how === 'window' ? 'popup' : 'stay';
      return /^(https?|mailto):$/.test(u.protocol) ? 'browser' : 'deny';
    }
    return 'deny';
  }
  if (kind === 'x') return 'tab';
  if (kind === 'auth') return 'link'; // no sign-in page in this app (2026-12-25): the computer's own recognition instead
  if (kind === 'app') return how === 'window' ? 'tab' : 'stay';
  return kind === 'external' ? 'browser' : 'deny';
}

// '/plumbing.html', 'plumbing.html', 'https://justhodl.ai/x' -> absolute URL on the site.
function toSiteUrl(pathOrUrl) {
  const s = String(pathOrUrl || '').trim();
  if (/^https?:\/\//i.test(s)) return s;
  return SITE + (s.startsWith('/') ? s : '/' + s);
}

// The same page? (ignores the query cache-busters the site adds, keeps the hash)
function samePage(a, b) {
  try {
    const x = new URL(a), y = new URL(b);
    return x.host === y.host && x.pathname.replace(/\/index\.html$/, '/') === y.pathname.replace(/\/index\.html$/, '/');
  } catch (e) { return false; }
}

// A chart tab's symbol and interval, read from chart.html's address (#s=NVDA&tf=1D). null when it is not the chart.
function chartState(url) {
  let u;
  try { u = new URL(url); } catch (e) { return null; }
  if (!/\/chart\.html$/.test(u.pathname)) return null;
  const h = new URLSearchParams(String(u.hash || '').replace(/^#/, ''));
  const q = u.searchParams;
  const sym = cleanSymbol(h.get('s') || q.get('s') || '');
  const tf = String(h.get('tf') || q.get('tf') || '').replace(/[^A-Za-z0-9]/g, '').slice(0, 6);
  return { symbol: sym, tf };
}

// What a user may type as a ticker or chart id: NVDA, BRK.B, BTC-USD, ES=F, NASDAQ:AAPL, ^VIX, FRED:DGS10.
function cleanSymbol(s) {
  const t = String(s || '').trim().toUpperCase();
  return /^[A-Z0-9^][A-Z0-9_.:=!^\-/]{0,31}$/.test(t) ? t : '';
}
function looksLikeTicker(q) {
  const t = String(q || '').trim();
  return /^\^?[A-Za-z]{1,5}([.\-=][A-Za-z0-9]{1,4})?!?$/.test(t) || /^[A-Za-z_]{2,12}:[A-Za-z0-9_.\-=!^]{1,24}$/.test(t);
}
function chartUrl(symbol, tf) {
  const s = cleanSymbol(symbol);
  const parts = [];
  if (s) parts.push('s=' + encodeURIComponent(s));
  if (tf) parts.push('tf=' + encodeURIComponent(String(tf).replace(/[^A-Za-z0-9]/g, '')));
  return toSiteUrl('/chart.html' + (parts.length ? '#' + parts.join('&') : ''));
}

// A series id from the search library keeps its case and can be long: fred:UNRATE, lib:dol/ar539.AK.iur,
// bis:WS_XRU:A.AT.EUR.A. No spaces, quotes or angle brackets; the chart reads it from #s= as it is.
function cleanSeriesId(s) {
  const t = String(s || '').trim();
  return /^[A-Za-z0-9^][^\s<>"'`\\]{0,239}$/.test(t) ? t : '';
}
function seriesUrl(id, tf) {
  const s = cleanSeriesId(id);
  const parts = [];
  if (s) parts.push('s=' + encodeURIComponent(s));
  if (tf) parts.push('tf=' + encodeURIComponent(String(tf).replace(/[^A-Za-z0-9]/g, '')));
  return toSiteUrl('/chart.html' + (parts.length ? '#' + parts.join('&') : ''));
}

// justhodl://open/plumbing.html  ->  https://justhodl.ai/plumbing.html ; justhodl://desk/plumbing -> {desk}
function parseDeepLink(link) {
  let u;
  try { u = new URL(link); } catch (e) { return null; }
  if (u.protocol !== 'justhodl:') return null;
  const kind = u.hostname;
  if (kind === 'youtube') { const code = u.searchParams.get('code') || ''; return { type: 'youtube', code: /^[\w-]{8,300}$/.test(code) ? code : '' }; }   // his browser comes back from Google (youtube.js)
  const rest = decodeURIComponent(u.pathname.replace(/^\/+/, ''));
  if (kind === 'desk' && /^[A-Za-z0-9_]+$/.test(rest)) return { type: 'desk', key: rest };
  if (kind === 'chart' && cleanSymbol(rest)) return { type: 'chart', symbol: cleanSymbol(rest) };
  if (kind === 'open' && /^[A-Za-z0-9_\-./]+$/.test(rest) && !rest.includes('..')) return { type: 'page', url: toSiteUrl('/' + rest) + (u.search || '') + (u.hash || '') };
  return null;
}

// Electron's user agent names Electron and the app; some sign-in pages refuse that. Keep the Chrome part.
function cleanUserAgent(ua) {
  return String(ua || '').replace(/\s+Electron\/\S+/g, '').replace(/\s+(?:justhodl-desktop|JustHodl(?:\s|%20)?AI)\/\S+/gi, '').replace(/\s{2,}/g, ' ').trim();
}

module.exports = { classify, decide, toSiteUrl, samePage, parseDeepLink, cleanUserAgent, hostMatches, chartState, cleanSymbol, looksLikeTicker, chartUrl, cleanSeriesId, seriesUrl };
