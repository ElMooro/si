/* A listing that changed its ticker goes on under the new one, on the /yf-ohlc route.
 *
 * 2026-12-22 (ops 14838): NYSE:BK stopped at 2026-05-21, NASDAQ:PSKY at 2026-10-05, NYSE:EQR in August. Nothing was wrong with the
 * banks: Bank of New York trades as BNY, Paramount as SKYD, Equity Residential as VMRK, and Yahoo and FMP keep the whole history
 * under the new letters. data/ticker-changes.json (justhodl-reference-shelf, daily, from FMP's list of symbol changes) says which
 * old tickers belong to a listing that still trades; a ticker somebody uses today is never in it.
 *
 * Rule: a daily bank for such a ticker that ended more than 5 days ago gets the days after its last bar from Yahoo's bars of the
 * new ticker, only when both show the same prices on the newest 30 days they share (median gap within 1%). A week or month view,
 * or a ticker with no bank, is drawn from the new ticker's own bars. Nothing is written anywhere. */
import {sameCoinDaily, formingBars, bankLastDay, utcToday} from './crypto-tape.js';
import {yahooDayBars} from './stale-tail.js';
import {yahooResultToBars} from './warehouse-ohlc.js';

export const CHANGE_RULE = {min_days: 5, window_days: 30, max_median_distance: 0.01};
export const CHANGE_MIN_GAP_DAYS = 5;
const UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120 Safari/537.36", "Accept": "application/json"};

/* {to, on, name} for an old US ticker, else null. Any failure is null: the ticker is served as it is. */
export async function nowCalled(base, symbol, fetchImpl = fetch) {
  const s = String(symbol || '').trim().toUpperCase();
  if (!/^[A-Z]{1,5}([.-][A-Z])?$/.test(s)) return null;
  try {
    const r = await fetchImpl(base + '/data/ticker-changes.json', {cf: {cacheTtl: 3600, cacheEverything: true}});
    if (!r || !r.ok) return null;
    const row = ((await r.json()).renamed || {})[s.replace('-', '.')];
    return row && /^[A-Z]{1,5}([.][A-Z])?$/.test(row.to || '') && row.to !== s ? row : null;
  } catch (e) {
    return null;
  }
}

export function ended(pack, nowMs = Date.now()) {
  const last = bankLastDay(pack && pack.bars), today = utcToday(nowMs);
  return !!last && (today - last) / 86400 > CHANGE_MIN_GAP_DAYS;
}

function yahooURL(to, interval, p1, nowMs) {
  return `https://query1.finance.yahoo.com/v8/finance/chart/${encodeURIComponent(to.replace('.', '-'))}?interval=${interval}&period1=${p1}&period2=${Math.ceil(nowMs / 300000) * 300}`;
}

/* The bank pack carried on under the new ticker; `pack` may be null (no bank). Returns the pack as it came when there is nothing to add. */
export async function carryOn(base, symbol, pack, interval = '1d', fetchImpl = fetch, nowMs = Date.now()) {
  if (pack && !ended(pack, nowMs)) return pack;
  const row = await nowCalled(base, symbol, fetchImpl);
  if (!row) return pack;
  const note = {ticker_now: row.to, ticker_changed_on: row.on, ticker_now_name: row.name || null};
  try {
    const last = pack ? bankLastDay(pack.bars) : 0;
    const daily = interval === '1d' && pack;
    const resp = await fetchImpl(yahooURL(row.to, interval, daily ? last - 45 * 86400 : 0, nowMs), {headers: UA, cf: {cacheTtl: 300, cacheEverything: true}});
    if (!resp || !resp.ok) return pack ? Object.assign({}, pack, note) : pack;
    const doc = await resp.json();
    if (!daily) {
      const bars = yahooResultToBars(doc);
      return bars.length > 1 && (!pack || bankLastDay(bars) > last) ? Object.assign({bars, source: 'yahoo'}, note) : (pack ? Object.assign({}, pack, note) : pack);
    }
    const outside = yahooDayBars(doc), verdict = sameCoinDaily(outside, pack.bars, CHANGE_RULE);
    if (!verdict.same || verdict.unjudged) {
      return Object.assign({}, pack, note, {tail_refused: {source: 'yahoo ' + row.to, shared_days: verdict.days, median_distance: verdict.median, unjudged: !!verdict.unjudged}});
    }
    const added = formingBars(pack, outside, last, utcToday(nowMs));
    return added ? Object.assign({}, pack, note, {bars: added.bars, source: String(pack.source || 'warehouse') + '+yahoo', tail_source: 'yahoo ' + row.to, tail_added: added.added}) : Object.assign({}, pack, note);
  } catch (e) {
    return pack ? Object.assign({}, pack, note) : pack;
  }
}
