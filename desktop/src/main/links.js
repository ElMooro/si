'use strict';
// Pure URL rules (unit-tested): what stays in the app, what goes to the browser.
const { SITE, APP_HOSTS, AUTH_HOSTS } = require('./config');

function hostMatches(host, list) {
  host = String(host || '').toLowerCase();
  return list.some(h => (h.startsWith('.') ? host.endsWith(h) || host === h.slice(1) : host === h));
}

// 'app' | 'auth' | 'external' | 'blocked'
function classify(url) {
  let u;
  try { u = new URL(url); } catch (e) { return 'blocked'; }
  if (u.protocol === 'about:' || u.protocol === 'data:' || u.protocol === 'blob:') return 'app';
  if (u.protocol === 'file:') return 'app';
  if (u.protocol === 'mailto:' || u.protocol === 'tel:') return 'external';
  if (u.protocol !== 'https:' && u.protocol !== 'http:') return 'blocked';
  if (hostMatches(u.hostname, APP_HOSTS)) return 'app';
  if (hostMatches(u.hostname, AUTH_HOSTS)) return 'auth';
  return 'external';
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

// justhodl://open/plumbing.html  ->  https://justhodl.ai/plumbing.html ; justhodl://desk/plumbing -> {desk}
function parseDeepLink(link) {
  let u;
  try { u = new URL(link); } catch (e) { return null; }
  if (u.protocol !== 'justhodl:') return null;
  const kind = u.hostname;
  const rest = decodeURIComponent(u.pathname.replace(/^\/+/, ''));
  if (kind === 'desk' && /^[A-Za-z0-9_]+$/.test(rest)) return { type: 'desk', key: rest };
  if (kind === 'open' && /^[A-Za-z0-9_\-./]+$/.test(rest) && !rest.includes('..')) return { type: 'page', url: toSiteUrl('/' + rest) + (u.search || '') + (u.hash || '') };
  return null;
}

// Electron's user agent names Electron and the app; some sign-in pages refuse that. Keep the Chrome part.
function cleanUserAgent(ua) {
  return String(ua || '').replace(/\s+Electron\/\S+/g, '').replace(/\s+(?:justhodl-desktop|JustHodl(?:\s|%20)?AI)\/\S+/gi, '').replace(/\s{2,}/g, ' ').trim();
}

module.exports = { classify, toSiteUrl, samePage, parseDeepLink, cleanUserAgent, hostMatches };
