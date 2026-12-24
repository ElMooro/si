/* The days after a stale bank's last bar, for currencies, futures and indexes on the daily /yf-ohlc route.
 *
 * 2026-12-15 (Khalid's second chart, ops 8040 / 8041): the warehouse answers the FIRST bank it holds for a symbol, however old.
 * EURUSD=X was served from data/warm/tv-bars/universe/FX__EURUSD.json.gz, last bar 2026-10-02; ^VIX from TVC__VIX, last bar
 * 2026-09-04; GC=F and USDJPY=X from SymDir copies ending 2026-12-11, while Yahoo had every session to today. Both charts
 * ask this route, so both drew a line that stopped.
 *
 * Rule (the crypto tape's rule, made stricter for prices that move less): Yahoo's daily bars for the SAME symbol are read from
 * 45 days before the bank's last bar. They are used only when they are the same instrument as the bank: on the newest 30 days
 * both hold, the median close gap is within 0.5% for a currency pair and 1% for a future or index. Then only the days AFTER
 * the bank's last bar are added (today's forming bar included); the banked bars are never changed. A bank older than 290
 * days is left as it is, and a refusal is named in the answer. Nothing is written anywhere. */
import {utcDay} from './warehouse-ohlc.js';
import {currencyDays} from './currency-days.js';
import {sameCoinDaily, formingBars, bankLastDay, utcToday} from './crypto-tape.js';

export const TAIL_RULE_FX = {min_days: 5, window_days: 30, max_median_distance: 0.005};
export const TAIL_RULE_OTHER = {min_days: 5, window_days: 30, max_median_distance: 0.01};
export const TAIL_MAX_GAP_DAYS = 290;
export const TAIL_LOOKBACK_DAYS = 45;
const UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120 Safari/537.36", "Accept": "application/json"};
const POLICY = "Days after the bank's last bar come from Yahoo's daily bars for the same symbol, only when Yahoo matches the banked closes (median gap on the newest 30 shared days within 0.5% for a currency pair, 1% for a future or index). Banked bars are never changed.";

/* Currency pairs (EURUSD=X), futures (GC=F), Yahoo indexes (^VIX) and the dollar index. Stocks, funds and coins have lanes of their own. */
export function tailEligible(symbol) {
  const s = String(symbol || '').trim().toUpperCase();
  return /^[A-Z]{6}=X$/.test(s) || /^[A-Z]{1,3}=X$/.test(s) || /^[A-Z0-9]{1,6}=F$/.test(s) || /^\^[A-Z0-9.]{1,12}$/.test(s) || s === 'DX-Y.NYB';
}

export function tailRule(symbol) {
  return /=X$/i.test(String(symbol || '')) ? TAIL_RULE_FX : TAIL_RULE_OTHER;
}

/* Yahoo's chart answer as day bars. Each bar's day is read in the exchange's own clock (timestamp + gmtoffset), so a London
 * midnight stamp in summer (23:00 UTC the day before) lands on its own day. */
export function yahooDayBars(data) {
  const res = data && data.chart && data.chart.result && data.chart.result[0];
  const ts = (res && res.timestamp) || [];
  const off = Number(res && res.meta && res.meta.gmtoffset) || 0;
  const q = (res && res.indicators && res.indicators.quote && res.indicators.quote[0]) || {};
  const currency = /=X$/i.test(String((res && res.meta && res.meta.symbol) || ''));
  const m = new Map();
  for (let i = 0; i < ts.length; i++) {
    const o = q.open && q.open[i], h = q.high && q.high[i], l = q.low && q.low[i], c = q.close && q.close[i];
    if (![o, h, l, c].every(v => typeof v === 'number' && Number.isFinite(v) && v > 0)) continue;
    // a currency's day is stamped at midnight in London: 23:00 UTC the day before in summer, also when it is read in winter
    const day = utcDay(Number(ts[i]) + (currency && Number(ts[i]) % 86400 === 82800 ? 3600 : off));
    if (!day) continue;
    const v = q.volume && q.volume[i];
    m.set(day, {time: day, open: o, high: h, low: l, close: c, value: typeof v === 'number' && Number.isFinite(v) && v > 0 ? v : null});
  }
  const days = [...m.values()].sort((a, b) => a.time - b.time);
  return currency ? currencyDays(days) : days;                                    // Yahoo closes a currency's day where it opened
}

/* Is the bank behind? Pure. -> {last, today, gapDays} or null when it is current, empty, or too old to carry on. */
export function tailNeeded(bars, nowMs) {
  const last = bankLastDay(bars), today = utcToday(nowMs);
  if (!last || last >= today) return null;
  const gapDays = Math.round((today - last) / 86400);
  if (gapDays > TAIL_MAX_GAP_DAYS) return null;
  return {last, today, gapDays};
}

/* Pure: the bank pack with the outside days added, or the pack with the refusal named. */
export function joinTail(pack, outside, symbol, nowMs) {
  const need = tailNeeded(pack && pack.bars, nowMs);
  if (!need || !outside || !outside.length) return pack;
  const verdict = sameCoinDaily(outside, pack.bars, tailRule(symbol));
  if (!verdict.same || verdict.unjudged) {
    return Object.assign({}, pack, {tail_refused: {source: 'yahoo', shared_days: verdict.days, median_distance: verdict.median, unjudged: !!verdict.unjudged}});
  }
  const added = formingBars(pack, outside, need.last, need.today);
  if (!added) return pack;
  const named = String(pack.source || 'warehouse');
  return Object.assign({}, pack, {
    bars: added.bars,
    source: named.split('+').includes('yahoo') ? named : named + '+yahoo',
    tail_source: 'yahoo',
    tail_added: added.added,
    tail_from: new Date((need.last + 86400) * 1000).toISOString().slice(0, 10),
    tail_match: {shared_days: verdict.days, median_distance: verdict.median},
    tail_policy: POLICY
  });
}

/* The route's step: a daily bank for an eligible symbol that is behind gets Yahoo's newer days. Any failure serves the bank as it is. */
export async function staleTail(symbol, pack, fetchImpl = fetch, nowMs = Date.now()) {
  try {
    if (!pack || !Array.isArray(pack.bars) || !pack.bars.length || !tailEligible(symbol)) return pack;
    if ((pack.span && pack.span !== 'day') || (pack.mult && pack.mult !== 1)) return pack;
    const need = tailNeeded(pack.bars, nowMs);
    if (!need) return pack;
    const p1 = need.last - TAIL_LOOKBACK_DAYS * 86400, p2 = Math.ceil(nowMs / 300000) * 300;   // p2 on a 5-minute step, so the edge copy is shared
    const url = `https://query1.finance.yahoo.com/v8/finance/chart/${encodeURIComponent(String(symbol).trim().toUpperCase())}?interval=1d&period1=${p1}&period2=${p2}`;
    const resp = await fetchImpl(url, {headers: UA, cf: {cacheTtl: 300, cacheEverything: true}});
    if (!resp || !resp.ok) return pack;
    return joinTail(pack, yahooDayBars(await resp.json()), symbol, nowMs);
  } catch (e) {
    return pack;
  }
}
