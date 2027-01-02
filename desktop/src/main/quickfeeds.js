// Feeds for the coloured buttons News and Economic calendar (Khalid 2026-12-16 23:31 UTC:
// "add one icon for: Economic calendar, one for News, one for Stock Scanner and one for Stock Analysis").
// Pure functions; the Watcher in watch.js fetches the documents and keeps the results in its state.
'use strict';

const NEWS_DOC = 'data/finviz-news.json';
const EARNINGS_DOC = 'data/earnings.json';

function str(v) { return v == null ? '' : String(v).trim(); }
function num(v) { const n = typeof v === 'number' ? v : parseFloat(v); return isFinite(n) ? n : null; }

// Market headlines: news and blog posts together, newest first, one row per title, https links only.
// Each row keeps its tickers so the panel can show which companies it is about.
function marketNews(doc, { limit = 30 } = {}) {
  if (!doc || typeof doc !== 'object') return [];
  const all = [].concat(Array.isArray(doc.news) ? doc.news : [], Array.isArray(doc.blogs) ? doc.blogs : []);
  const seen = new Set(), out = [];
  for (const x of all) {
    if (!x || typeof x !== 'object') continue;
    const title = str(x.title), url = str(x.url);
    if (!title || !/^https:\/\/[^\s"'<>]+$/i.test(url)) continue;
    const key = title.toLowerCase();
    if (seen.has(key)) continue;
    seen.add(key);
    const tickers = str(x.ticker).toUpperCase().split(',').map(s => s.trim()).filter(s => /^[A-Z][A-Z0-9.\-]{0,9}$/.test(s)).slice(0, 4);
    out.push({ title, source: str(x.source), date: str(x.date), url, tickers });
  }
  return out.sort((a, b) => (a.date < b.date ? 1 : a.date > b.date ? -1 : 0)).slice(0, limit);
}

// Earnings in the next `days` days: S&P 500 companies first, then the largest by market value, soonest day first
// inside each group (the earnings engine already orders its list this way; this keeps that order and trims it).
function earningsSoon(doc, now, { days = 7, limit = 20 } = {}) {
  const list = doc && Array.isArray(doc.upcoming) ? doc.upcoming : [];
  const today = new Date(now).toISOString().slice(0, 10);
  const end = new Date(now + days * 86400000).toISOString().slice(0, 10);
  const rows = [];
  for (const e of list) {
    if (!e || typeof e !== 'object') continue;
    const t = str(e.t).toUpperCase(), date = str(e.date);
    if (!/^[A-Z][A-Z0-9.\-]{0,9}$/.test(t) || !/^\d{4}-\d{2}-\d{2}$/.test(date) || date < today || date > end) continue;
    rows.push({ t, date, time: str(e.time).toUpperCase(), name: str(e.name), sp500: !!e.sp500, capB: num(e.mcap_b), eps: num(e.eps_e) });
  }
  rows.sort((a, b) => (a.date < b.date ? -1 : a.date > b.date ? 1 : 0) || (b.sp500 - a.sp500) || ((b.capB || 0) - (a.capB || 0)));
  // Keep each day's S&P 500 names first, but never let one busy day fill the whole list.
  const byDay = new Map();
  for (const r of rows) { if (!byDay.has(r.date)) byDay.set(r.date, []); byDay.get(r.date).push(r); }
  const per = Math.max(3, Math.ceil(limit / Math.max(1, byDay.size)));
  const out = [];
  for (const [, day] of byDay) out.push(...day.slice(0, per));
  return out.slice(0, limit);
}

module.exports = { NEWS_DOC, EARNINGS_DOC, marketNews, earningsSoon };
