// massive-standin.js - the chart's proxy answering without Massive (Polygon) when Massive will not.
//
// Massive is about to close the account (Khalid, 2026-11-29; 2026-12-01: "The chart's proxy").  Four routes of this
// Worker asked it: /stream and /quotes (the stock snapshot), /ohlc (bars the warehouse does not hold, and the forming
// tail) and /poly/<kind> (what the chart's panels read).  The rule is the fleet's (aws/shared/massive_standin.py):
//
//   Massive is asked as before.  Only when it REFUSES (HTTP 401 / 402 / 403) is the request answered from FMP, the
//   subscription already paid for, in Massive's own shape.  There is no switch to forget: the day the account
//   closes, Massive refuses and the stand-in answers.
//
// A REHEARSAL answers one request as if Massive were switched off (it is not asked at all): the request carries
// ?rehearse=<sha256 of "massive-off:" + FMP's key>, which only a holder of that key can form; the key itself is never
// sent.  Everyone else's requests are untouched.  (The Worker's bindings are a reviewed baseline - scripts/
// worker_release.py refuses a deploy whose configuration differs - so the rehearsal is not a variable or a secret.)
//
// What a stand-in answer is not: it carries no trade outside the regular session (FMP's quote is the session's last
// price; its bars finer than a day run 09:30 to 16:00 New York), no vw, no trade count.  It says so: "stand_in".
import {aggregateBars} from './warehouse-ohlc.js';

const FMP = 'https://financialmodelingprep.com/stable/';
const REFUSED = new Set([401, 402, 403]);
const DAY = 86400;
// how many calendar days one FMP request of an interval reaches back, measured 2026-12-02 (ops 7140)
const REACH = {'1min': 3, '5min': 7, '15min': 20, '30min': 40, '1hour': 60, '4hour': 120};
const MAX_PAGES = 5;

export const refused = status => REFUSED.has(Number(status));
export const massiveOff = env => String((env && env.MASSIVE_MODE) || '').toLowerCase() === 'off';   // set by rehearsal() only
/* Answers given while Massive is switched off (a rehearsal) keep a shelf of their own in the Worker's cache:
   a rehearsal never reads what a visitor was given, and nothing it is given is handed to a visitor.
   A refusal by Massive itself uses the ordinary shelf: that IS what every visitor gets that day. */
export const cacheSpace = env => massiveOff(env) ? 'massive-off/' : '';

// env for this one request: with Massive off when the request proves it holds FMP's key, else env itself.
export async function rehearsal(url, env) {
  const given = url.searchParams.get('rehearse') || '';
  if (!/^[a-f0-9]{64}$/.test(given) || !env || !env.FMP_KEY) return env;
  const want = [...new Uint8Array(await crypto.subtle.digest('SHA-256', new TextEncoder().encode('massive-off:' + env.FMP_KEY)))].map(b => b.toString(16).padStart(2, '0')).join('');
  let apart = 0;
  for (let i = 0; i < 64; i++) apart |= want.charCodeAt(i) ^ given.charCodeAt(i);
  return apart === 0 ? Object.create(env, {MASSIVE_MODE: {value: 'off', enumerable: true}}) : env;
}
export const fmpSymbol = t => String(t || '').toUpperCase().replace('.', '-');
const num = v => (typeof v === 'number' && Number.isFinite(v)) ? v : null;

// Seconds to add to New York's wall clock to get UTC, at an instant (ms).
export function newYorkOffset(ms) {
  const p = Object.fromEntries(new Intl.DateTimeFormat('en-US', {timeZone: 'America/New_York', year: 'numeric', month: '2-digit', day: '2-digit',
    hour: '2-digit', minute: '2-digit', second: '2-digit', hourCycle: 'h23'}).formatToParts(new Date(ms)).map(x => [x.type, x.value]));
  return Math.round((ms - Date.UTC(+p.year, +p.month - 1, +p.day, +p.hour, +p.minute, +p.second)) / 1000);
}

// 'YYYY-MM-DD' or 'YYYY-MM-DD HH:MM[:SS]' on New York's clock -> epoch seconds (null when it is not one).
export function newYorkEpoch(text) {
  const m = /^(\d{4})-(\d{2})-(\d{2})(?:[ T](\d{2}):(\d{2})(?::(\d{2}))?)?/.exec(String(text || ''));
  if (!m) return null;
  const wall = Date.UTC(+m[1], +m[2] - 1, +m[3], +(m[4] || 0), +(m[5] || 0), +(m[6] || 0));
  return Math.floor(wall / 1000) + newYorkOffset(wall + 5 * 3600 * 1000);
}

async function fmp(path, env, ttl) {
  const key = (env && env.FMP_KEY) || '';
  if (!key) return null;
  try {
    const r = await fetch(FMP + path + (path.includes('?') ? '&' : '?') + 'apikey=' + key, {cf: {cacheTtl: ttl, cacheEverything: true}});
    if (!r.ok) return null;
    const d = await r.json();
    return Array.isArray(d) ? d : null;
  } catch (e) { return null; }
}

// ---------------------------------------------------------------------------------------------- quotes
// One FMP quote in the shape of one ticker of Massive's stock snapshot.
export function quoteToTicker(q, ticker) {
  const price = num(q.price), prev = num(q.previousClose), stamp = num(q.timestamp);
  const day = {};
  for (const [k, v] of [['o', num(q.open)], ['h', num(q.dayHigh)], ['l', num(q.dayLow)], ['c', price], ['v', num(q.volume)]]) if (v !== null) day[k] = v;
  const out = {ticker, day, updated: stamp ? stamp * 1e9 : 0};
  if (price !== null && stamp) out.lastTrade = {p: price, t: stamp * 1e9};
  if (prev) {
    out.prevDay = {c: prev};
    if (price !== null) { out.todaysChange = +(price - prev).toFixed(4); out.todaysChangePerc = +((price / prev - 1) * 100).toFixed(4); }
  }
  return out;
}

export async function standInSnapshot(tickers, env, ttl = 10) {
  const want = new Map((tickers || []).map(t => [fmpSymbol(t), String(t).toUpperCase()]).filter(([s]) => /^[A-Z0-9\-^]{1,12}$/.test(s)));
  if (!want.size) return null;
  const rows = await fmp('batch-quote?symbols=' + [...want.keys()].map(encodeURIComponent).join(','), env, ttl);
  if (!rows) return null;
  return {status: 'OK', tickers: rows.filter(q => q && want.has(q.symbol) && num(q.price) > 0).map(q => quoteToTicker(q, want.get(q.symbol))),
    stand_in: {source: 'fmp batch-quote', not_carried: ['trades outside the regular session', 'min', 'vw']}};
}

// Massive's stock snapshot for a list of tickers: its own answer while it answers, FMP's quotes when it refuses.
export async function snapshotTickers(snapUrl, tickers, env, init) {
  if (!massiveOff(env)) {
    const r = init ? await fetch(snapUrl, init) : await fetch(snapUrl);
    if (!refused(r.status)) return r.json();
  }
  const given = (await standInSnapshot(tickers, env)) || {tickers: []};
  return given.tickers.length ? given : (await yahooSnapshot(tickers)) || given;
}

// FMP answers nothing either (2027-01-01: its plan's 30 day allowance was used up, so quotes, alerts and headlines were empty): Yahoo's free
// list of last prices, twenty names a request. It carries the last price and the close before, no volume and no day range.
export function yahooTickers(doc, want) {
  const out = [];
  for (const [symbol, x] of Object.entries(doc || {})) {
    if (!want.has(symbol) || !x || !Array.isArray(x.close)) continue;
    let i = x.close.length - 1; while (i >= 0 && !(num(x.close[i]) > 0)) i--;
    if (i < 0) continue;
    out.push(quoteToTicker({price: x.close[i], previousClose: num(x.previousClose) ?? num(x.chartPreviousClose), timestamp: num((x.timestamp || [])[i])}, want.get(symbol)));
  }
  return out;
}
const YAHOO = {headers: {'User-Agent': 'Mozilla/5.0 (compatible; JustHodl/1.0)', Accept: '*/*'}};
export async function yahooSnapshot(tickers, ttl = 60) {
  const want = new Map((tickers || []).map(t => [fmpSymbol(t), String(t).toUpperCase()]).filter(([s]) => /^[A-Z0-9\-^]{1,12}$/.test(s))), ids = [...want.keys()], parts = [];
  for (let i = 0; i < ids.length; i += 20) parts.push(ids.slice(i, i + 20));
  const docs = await Promise.all(parts.map(async p => {
    try { const r = await fetch('https://query1.finance.yahoo.com/v8/finance/spark?range=1d&interval=1d&symbols=' + p.map(encodeURIComponent).join(','), {...YAHOO, cf: {cacheTtl: ttl, cacheEverything: true}}); return r.ok ? await r.json() : null; } catch (e) { return null; }
  }));
  const rows = docs.flatMap(d => yahooTickers(d, want));
  return rows.length ? {status: 'OK', tickers: rows, stand_in: {source: 'yahoo', not_carried: ['volume', 'the day range', 'trades outside the regular session']}} : null;
}

// Yahoo's headlines of one name, in the shape of /news. Its feed gives the title, the link, the day and a line or two.
export function feedRows(xml) {
  const plain = s => String(s || '').replace(/<!\[CDATA\[([\s\S]*?)\]\]>/g, '$1').replace(/<[^>]*>/g, '').replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&quot;/g, '"').replace(/&#0?39;|&apos;/g, "'").replace(/&amp;/g, '&').trim();
  return String(xml || '').split(/<item[ >]/).slice(1, 21).map(x => {
    const of = k => plain((new RegExp('<' + k + '(?: [^>]*)?>([\\s\\S]*?)</' + k + '>').exec(x) || [])[1]), url = of('link'), at = Date.parse(of('pubDate'));
    let site = 'Yahoo Finance'; try { const h = new URL(url).hostname.replace(/^www\./, ''); if (!/yahoo\.com$/.test(h)) site = h; } catch (e) { return null; }
    return of('title') && /^https:\/\//.test(url) ? {title: of('title'), site, date: at ? newYorkText(at) : '', url, text: of('description').slice(0, 200), image: ''} : null;
  }).filter(Boolean);
}
const newYorkText = ms => new Date(ms - newYorkOffset(ms) * 1000).toISOString().slice(0, 19).replace('T', ' ');
export async function yahooHeadlines(ticker, ttl = 600) {
  try { const r = await fetch('https://feeds.finance.yahoo.com/rss/2.0/headline?region=US&lang=en-US&s=' + encodeURIComponent(fmpSymbol(ticker)), {...YAHOO, cf: {cacheTtl: ttl, cacheEverything: true}}); return r.ok ? feedRows(await r.text()) : []; } catch (e) { return []; }
}

// ---------------------------------------------------------------------------------------------- bars
function rowsToBars(rows, intraday) {
  const out = new Map();
  for (const x of rows || []) {
    const t = x && newYorkEpoch(x.date), c = x && num(x.close);
    if (t === null || c === null || c <= 0) continue;
    if (!intraday && String(x.date).length > 10) continue;
    out.set(t, {t: t * 1000, o: num(x.open) ?? c, h: num(x.high) ?? c, l: num(x.low) ?? c, c, v: num(x.volume) ?? 0});
  }
  return [...out.values()].sort((a, b) => a.t - b.t);
}

// The FMP interval a span and multiple are built from: [interval, its minutes or hours], or null.
export function intervalFor(span, mult) {
  if (span === 'minute') return mult % 30 === 0 ? ['30min', 30] : mult % 15 === 0 ? ['15min', 15] : mult % 5 === 0 ? ['5min', 5] : ['1min', 1];
  if (span === 'hour') return mult % 4 === 0 ? ['4hour', 4] : ['1hour', 1];
  return null;
}

const iso = s => new Date(s * 1000).toISOString().slice(0, 10);

// {results: [{t, o, h, l, c, v}], stand_in} for a Massive aggregates request, from FMP; null when FMP has none.
// FMP's windows of one request, asked side by side rather than one after another (ops 8097: a cold 4h view of SPY took longer than
// the chart waits, sixteen pages in a row). A window that ended more than three days ago no longer changes and is kept a day.
async function fmpWindows(windows, pathFor, env, ttl) {
  const old = Math.floor(Date.now() / 1000) - 3 * DAY;
  return Promise.all(windows.map(([from, to]) => fmp(pathFor(from, to), env, to < old ? Math.max(ttl, 86400) : ttl)));
}

export async function standInBars(q, env, ttl = 60, maxPages = MAX_PAGES) {
  const symbol = fmpSymbol(q.ticker);
  if (!/^[A-Z0-9\-^]{1,12}$/.test(symbol)) return null;
  const mult = Number(q.mult) || 1;
  let bars, source;
  if (q.tail) {
    const snap = await standInSnapshot([q.ticker], env, 15);
    const t = snap && snap.tickers[0];
    if (!t || !t.day || !t.day.c || !t.updated) return null;
    const day = newYorkEpoch(new Date(t.updated / 1e6 - newYorkOffset(t.updated / 1e6) * 1000).toISOString().slice(0, 10));
    bars = [{t: day * 1000, o: t.day.o ?? t.day.c, h: t.day.h ?? t.day.c, l: t.day.l ?? t.day.c, c: t.day.c, v: t.day.v ?? 0}];
    source = 'fmp batch-quote';
  } else if (['day', 'week', 'month'].includes(q.span)) {
    const rows = await fmp(`historical-price-eod/full?symbol=${encodeURIComponent(symbol)}&from=${q.from}&to=${q.to}`, env, 300);
    if (!rows) return null;
    bars = rowsToBars(rows, false);
    source = 'fmp historical-price-eod';
  } else {
    const iv = intervalFor(q.span, mult);
    if (!iv) return null;
    const windows = [];
    let to = Math.floor(Date.parse(q.to + 'T00:00:00Z') / 1000);
    const first = Math.floor(Date.parse(q.from + 'T00:00:00Z') / 1000);
    for (let page = 0; page < maxPages && to >= first; page++) {
      const from = Math.max(first, to - (REACH[iv[0]] - 1) * DAY);
      windows.push([from, to]);
      to = from - DAY;
    }
    const parts = await fmpWindows(windows, (from, to) => `historical-chart/${iv[0]}?symbol=${encodeURIComponent(symbol)}&from=${iso(from)}&to=${iso(to)}`, env, ttl);
    if (!parts[0]) return null;
    const rows = [];
    for (let page = 0; page < parts.length; page++) {
      const got = parts[page];
      if (page && (!got || !got.length)) break;
      rows.push(...got);
    }
    bars = rowsToBars(rows, true);
    source = 'fmp historical-chart ' + iv[0];
    if (iv[1] !== mult) {
      const grouped = aggregateBars(bars.map(b => ({time: b.t / 1000, open: b.o, high: b.h, low: b.l, close: b.c, value: b.v})), q.span, mult, q.span, iv[1]);
      bars = grouped.map(b => ({t: b.time * 1000, o: b.open, h: b.high, l: b.low, c: b.close, v: b.value ?? 0}));
    }
  }
  if (!q.tail && (['week', 'month'].includes(q.span) || (q.span === 'day' && mult > 1))) {
    const grouped = aggregateBars(bars.map(b => ({time: b.t / 1000, open: b.o, high: b.h, low: b.l, close: b.c, value: b.v})), q.span, mult, 'day', 1);
    bars = grouped.map(b => ({t: b.time * 1000, o: b.open, h: b.high, l: b.low, c: b.close, v: b.value ?? 0}));
  }
  return {status: 'OK', ticker: q.ticker, results: bars, resultsCount: bars.length, adjusted: true, stand_in: {source, not_carried: ['vw', 'n', 'bars outside the regular session']}};
}

// Massive's aggregates for the /ohlc route: its own answer while it answers, FMP's bars when it refuses.
export async function massiveBars(aggUrl, q, env, init) {
  if (!massiveOff(env)) {
    /* Massive counts limit= in BASE bars (the minutes under an hour bar), so a long window of bars finer than a day asked
       oldest-first is cut at the old end: the chart's 1h view ended 629 days back, 4h 630, 30m 260 (ops 7149, 2026-12-02).
       Such bars are asked newest-first and turned round; a window that fits is the same bars either way. */
    const newestFirst = (q.span === 'minute' || q.span === 'hour') && !q.tail && aggUrl.includes('&sort=asc&');
    const r = await fetch(newestFirst ? aggUrl.replace('&sort=asc&', '&sort=desc&') : aggUrl, init);
    /* 2026-12-16 (Khalid: "4h time frame doesnt show full history it stops at 27 oct 26"): Massive's free plan answers 429 when asked
       more than a few times a minute, and that empty answer was cached and drawn as nothing (ops 8093: 1m, 5m, 1h and 4h failed
       at random). A busy or failing Massive is now answered like a refusal: from FMP. */
    if (!refused(r.status) && r.status !== 429 && r.status < 500) {
      const data = await r.json();
      /* Massive leaves "results" out of an answer with no bars (ops 8096: EURUSD 1h and 4h came back empty and the empty-answer step
         below never ran). Such an answer is read as an empty list. */
      if (newestFirst && data && typeof data === 'object' && !Array.isArray(data.results)) data.results = [];
      if (newestFirst && data && Array.isArray(data.results)) {
        data.results.reverse();
        if (data.next_url && data.results.length > 1) data.results.shift();   // cut short: the oldest bar may be a part of one
        if (data.next_url && data.results.length) await olderFromFmp(data, q, env, init && init.cf && init.cf.cacheTtl);
      }
      /* A pair Massive's stock plan does not carry (EURUSD, GBPJPY ...) came back empty on every interval finer than a day (ops 8094);
         FMP carries its intraday bars. */
      if (newestFirst && data && Array.isArray(data.results) && !data.results.length) {
        const deep = await standInBars(q, env, init && init.cf && init.cf.cacheTtl, windowPages(q));
        if (deep && deep.results && deep.results.length) return deep;
      }
      return data;
    }
  }
  /* The whole asked window, not the first five FMP pages (ops 8096: a busy Massive gave NVDA 4h only from 2025-04-28). */
  const pages = !q.tail && (q.span === 'minute' || q.span === 'hour') ? windowPages(q) : MAX_PAGES;
  return (await standInBars(q, env, init && init.cf && init.cf.cacheTtl, pages)) || {results: []};
}

// Massive's newest-first answer was cut at 50,000 base bars (minutes), so every stock interval finer than a day began about
// 50 sessions back (ops 8093: SPY 15m to 12h all started 2026-09-28). The window before Massive's oldest bar comes from FMP's
// intraday history (the paid plan already in the system), paged back to the start of the asked window, and is put in front.
// data.older names it, so the source line says which bars are whose.
export const OLDER_PAGES = 16;
// FMP pages that cover the asked window of a span finer than a day, within OLDER_PAGES.
export function windowPages(q, toSec) {
  const iv = intervalFor(q.span, Number(q.mult) || 1);
  if (!iv || !q.from) return MAX_PAGES;
  const to = toSec || Math.floor(Date.parse(q.to + 'T00:00:00Z') / 1000);
  return Math.max(1, Math.min(OLDER_PAGES, Math.ceil((to - Date.parse(q.from + 'T00:00:00Z') / 1000) / DAY / REACH[iv[0]]) + 1));
}
async function olderFromFmp(data, q, env, ttl) {
  const firstMs = data.results[0].t, firstDay = Math.floor(firstMs / 1000 / DAY) * DAY;
  if (!q.from || iso(firstDay) <= q.from) return;
  const iv = intervalFor(q.span, Number(q.mult) || 1);
  if (!iv) return;
  const pages = windowPages(q, firstDay);
  let got = null;
  try { got = await standInBars({...q, to: iso(firstDay)}, env, ttl, pages); } catch (e) { got = null; }
  const older = got && Array.isArray(got.results) ? got.results.filter(b => b.t < firstMs) : [];
  if (!older.length) return;
  data.results = older.concat(data.results);
  data.older = {source: got.stand_in && got.stand_in.source || 'fmp', bars: older.length, from: iso(Math.floor(older[0].t / 1000)), to: iso(Math.floor(older[older.length - 1].t / 1000))};
}

// ---------------------------------------------------------------------------------------------- the chart's panels
const FREQ = {monthly: 12, quarterly: 4, 'semi-annual': 2, semiannual: 2, annual: 1, annually: 1, weekly: 52};

function closesToIndicator(kind, bars, q) {
  const closes = bars.map(b => b.c), n = closes.length, window = Math.max(1, parseInt(q.get('window') || (kind === 'rsi' ? '14' : kind === 'sma' ? '50' : '20'), 10));
  const ema = (xs, w) => { const k = 2 / (w + 1); const out = new Array(xs.length).fill(null); let e = null;
    for (let i = 0; i < xs.length; i++) { if (i < w - 1) continue; if (e === null) { let s = 0; for (let j = i - w + 1; j <= i; j++) s += xs[j]; e = s / w; } else e = xs[i] * k + e * (1 - k); out[i] = e; } return out; };
  let values = new Array(n).fill(null);
  if (kind === 'sma') { let s = 0; for (let i = 0; i < n; i++) { s += closes[i]; if (i >= window) s -= closes[i - window]; if (i >= window - 1) values[i] = {value: s / window}; } }
  else if (kind === 'ema') values = ema(closes, window).map(v => v === null ? null : {value: v});
  else if (kind === 'rsi') {
    let up = 0, down = 0;
    for (let i = 1; i < n; i++) {
      const d = closes[i] - closes[i - 1], g = Math.max(d, 0), l = Math.max(-d, 0);
      if (i <= window) { up += g; down += l; if (i === window) { up /= window; down /= window; values[i] = {value: down === 0 ? 100 : 100 - 100 / (1 + up / down)}; } }
      else { up = (up * (window - 1) + g) / window; down = (down * (window - 1) + l) / window; values[i] = {value: down === 0 ? 100 : 100 - 100 / (1 + up / down)}; }
    }
  } else if (kind === 'macd') {
    const fast = ema(closes, 12), slow = ema(closes, 26), line = closes.map((_, i) => fast[i] !== null && slow[i] !== null ? fast[i] - slow[i] : null);
    const start = line.findIndex(v => v !== null), sig = start < 0 ? [] : ema(line.slice(start), 9);
    for (let i = start; start >= 0 && i < n; i++) { const s = sig[i - start]; if (s !== null && s !== undefined) values[i] = {value: line[i], signal: s, histogram: line[i] - s}; }
  } else return null;
  const limit = Math.min(5000, Math.max(1, parseInt(q.get('limit') || '10', 10)));
  const out = [];
  for (let i = n - 1; i >= 0 && out.length < limit; i--) if (values[i]) out.push({timestamp: bars[i].t, ...values[i]});
  if ((q.get('order') || 'desc') === 'asc') out.reverse();
  return {status: 'OK', results: {values: out}};
}

// A Massive reference path the chart's panels ask -> FMP's answer in Massive's shape; null when FMP has none.
// Named fields only: no identifier (CUSIP, ISIN, FIGI, CIK) and no logo is passed on.
export async function standInReference(path, env) {
  const u = new URL(path, 'https://api.massive.com'), q = u.searchParams;
  let m;
  const ok = body => ({ok: true, host: 'fmp (stand-in)', status: 200, body: {...body, status: 'OK', stand_in: {source: 'fmp'}}});
  const sym = t => /^[A-Z0-9.\-]{1,12}$/.test(String(t || '')) ? String(t) : null;
  if (u.pathname === '/v2/reference/news' && sym(q.get('ticker'))) {
    const t = q.get('ticker'), rows = await fmp(`news/stock?symbols=${encodeURIComponent(fmpSymbol(t))}&limit=${Math.min(50, parseInt(q.get('limit') || '10', 10) || 10)}`, env, 300);
    if (!rows) return null;
    return ok({results: rows.filter(x => x && x.title && x.url).map(x => ({title: x.title, article_url: x.url, description: x.text || '', tickers: [t],
      published_utc: (() => { const e = newYorkEpoch(x.publishedDate); return e === null ? null : new Date(e * 1000).toISOString().replace('.000Z', 'Z'); })(),
      publisher: {name: x.publisher || x.site || ''}}))});
  }
  if (u.pathname === '/v3/reference/dividends' && sym(q.get('ticker'))) {
    const t = q.get('ticker'), rows = await fmp(`dividends?symbol=${encodeURIComponent(fmpSymbol(t))}&limit=${Math.min(100, parseInt(q.get('limit') || '10', 10) || 10)}`, env, 3600);
    if (!rows) return null;
    return ok({results: rows.filter(x => x && x.date && num(x.dividend) !== null).map(x => ({ticker: t, cash_amount: x.dividend, currency: 'USD', dividend_type: 'CD', ex_dividend_date: x.date,
      record_date: x.recordDate || null, pay_date: x.paymentDate || null, declaration_date: x.declarationDate || null, frequency: FREQ[String(x.frequency || '').toLowerCase()] ?? 0}))});
  }
  if (u.pathname === '/v3/reference/splits' && sym(q.get('ticker'))) {
    const t = q.get('ticker'), rows = await fmp(`splits?symbol=${encodeURIComponent(fmpSymbol(t))}&limit=${Math.min(100, parseInt(q.get('limit') || '10', 10) || 10)}`, env, 3600);
    if (!rows) return null;
    return ok({results: rows.filter(x => x && x.date && num(x.numerator) && num(x.denominator)).map(x => ({ticker: t, execution_date: x.date, split_from: x.denominator, split_to: x.numerator}))});
  }
  if ((m = /^\/v3\/reference\/tickers\/([A-Z0-9.\-]{1,12})$/.exec(u.pathname))) {
    const rows = await fmp(`profile?symbol=${encodeURIComponent(fmpSymbol(m[1]))}`, env, 3600), x = rows && rows[0];
    if (!x || !x.companyName) return null;
    const res = {ticker: m[1], name: x.companyName, market: 'stocks', locale: 'us', active: x.isActivelyTrading !== false, type: x.isEtf ? 'ETF' : x.isFund ? 'FUND' : x.isAdr ? 'ADRC' : 'CS',
      currency_name: String(x.currency || 'usd').toLowerCase(), primary_exchange: x.exchange || null, description: x.description || '', homepage_url: x.website || null,
      list_date: x.ipoDate || null, market_cap: num(x.marketCap), sic_description: x.industry || null, total_employees: parseInt(x.fullTimeEmployees, 10) || null, phone_number: x.phone || null,
      address: {address1: x.address || null, city: x.city || null, state: x.state || null, postal_code: x.zip || null}};
    return ok({results: Object.fromEntries(Object.entries(res).filter(([, v]) => v !== null))});
  }
  if ((m = /^\/v1\/related-companies\/([A-Z0-9.\-]{1,12})$/.exec(u.pathname))) {
    const rows = await fmp(`stock-peers?symbol=${encodeURIComponent(fmpSymbol(m[1]))}`, env, 3600);
    if (!rows) return null;
    return ok({ticker: m[1], results: rows.filter(x => x && /^[A-Z]{1,5}(-[A-Z])?$/.test(String(x.symbol || ''))).map(x => ({ticker: String(x.symbol).replace('-', '.')}))});   // US-listed names only
  }
  if ((m = /^\/v2\/snapshot\/locale\/us\/markets\/stocks\/tickers\/([A-Z0-9.\-]{1,12})$/.exec(u.pathname))) {
    const snap = await standInSnapshot([m[1]], env, 15);
    if (!snap || !snap.tickers.length) return null;
    return ok({ticker: snap.tickers[0]});
  }
  if ((m = /^\/v1\/indicators\/(rsi|sma|ema|macd)\/([A-Z0-9.\-]{1,12})$/.exec(u.pathname)) && (q.get('timespan') || 'day') === 'day') {
    const to = new Date(), from = new Date(to.getTime() - 700 * DAY * 1000);
    const got = await standInBars({ticker: m[2], mult: 1, span: 'day', from: from.toISOString().slice(0, 10), to: to.toISOString().slice(0, 10)}, env, 300);
    const body = got && got.results.length > 60 ? closesToIndicator(m[1], got.results, q) : null;
    return body ? ok(body) : null;
  }
  return null;
}

// ---------------------------------------------------------------------------------------------- coins
/* 2026-12-16 (Khalid: "4h time frame doesnt show full history it stops at 27 oct 26"): a coin's views finer than a day come from
   Coinbase's public candles, 300 a request and at most 4 requests, so bitcoin's 4h and 1h began 2026-10-27 (ops 8094). FMP carries
   the same coins' intraday bars for years, stamped on New York's clock (ops 8095: BTCUSD 1hour from FMP matches Coinbase's closes
   hour for hour). The hours before the venue's first candle are asked from FMP at the venue's own candle size and joined on only
   when FMP's closes over the venue's first two days are the same coin's (median within 0.5% on 12 or more shared bars).
   -> {rows: venue-shaped rows older than the venue's first, label: ' + fmp ...' or ''}. */
const COIN_IV = {60: ['1min', 2], 300: ['5min', 7], 900: ['15min', 30], 3600: ['1hour', 88], 21600: ['1hour', 88]};
export async function olderCoinRows(rows, product, baseSeconds, days, env, ttl = 600) {
  const none = {rows: [], label: ''};
  const m = /^([A-Z0-9]{1,10})-USD$/.exec(String(product || '').toUpperCase());
  const iv = COIN_IV[baseSeconds];
  if (!m || !iv || !Array.isArray(rows) || rows.length < 24 || !(Number(days) > 0)) return none;
  const first = rows[0].time, want = Math.floor(Date.now() / 1000) - Number(days) * DAY;
  if (first - want < baseSeconds * 24) return none;
  const overlapEnd = first + Math.max(2 * DAY, 16 * baseSeconds);   /* 2026-12-16 (ops 8105): two days are only 8 six-hour candles, short of the 12 the same-coin check needs, so bitcoin's 12h never got its years */
  const pages = Math.max(1, Math.min(OLDER_PAGES, Math.ceil((overlapEnd - want) / DAY / iv[1]) + 1));
  const windows = [];
  let to = overlapEnd;
  for (let page = 0; page < pages && to > want; page++) {
    const from = Math.max(want, to - (iv[1] - 1) * DAY);
    windows.push([from, to]);
    to = from - DAY;
  }
  const got = [];
  for (const part of await fmpWindows(windows, (from, to) => `historical-chart/${iv[0]}?symbol=${m[1]}USD&from=${iso(from)}&to=${iso(to)}`, env, ttl)) {
    if (!part || !part.length) break;
    got.push(...part);
  }
  let bars = rowsToBars(got, true).map(b => ({time: b.t / 1000, open: b.o, high: b.h, low: b.l, close: b.c, value: b.v}));
  if (baseSeconds === 21600) bars = aggregateBars(bars, 'hour', 6, 'hour', 1);
  const venue = new Map(rows.filter(r => r.time < overlapEnd).map(r => [r.time, r.close]));
  const apart = bars.filter(b => venue.has(b.time) && venue.get(b.time) > 0).map(b => Math.abs(b.close / venue.get(b.time) - 1)).sort((a, b) => a - b);
  if (apart.length < 12 || apart[Math.floor(apart.length / 2)] > 0.005) return none;
  const older = bars.filter(b => b.time < first && b.time >= want);
  if (!older.length) return none;
  return {rows: older, label: ` + fmp historical-chart ${iv[0]} ${iso(older[0].time)} to ${iso(older[older.length - 1].time)}`};
}
