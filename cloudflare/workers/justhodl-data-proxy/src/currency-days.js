/* 2026-12-24: Yahoo's daily bar of a currency closes where it opened (EURUSD=X, every year since 2011: the median body is a
 * hundredth of a percent while the day's range is six tenths), so its candles had no body and every close was a day late; and the
 * day, stamped at midnight in London, read as the day before all summer. The price the next day opens at is the price this day
 * ended at: against FMP's own daily close it is 0.04% away, Yahoo's figure 0.29%. Used only when the bars themselves show the
 * fault, on finished days, never across a gap of more than four days; the newest bar keeps the live price. Pure. */
const DAY = 86400, LONDON_SUMMER_MIDNIGHT = 82800;
export function currencyDays(bars) {
  if (!Array.isArray(bars) || bars.length < 2) return bars;
  const steps = [];
  for (let i = Math.max(1, bars.length - 60); i < bars.length; i++) steps.push(bars[i].time - bars[i - 1].time);
  steps.sort((a, b) => a - b);
  const step = steps[steps.length >> 1];
  if (step < 0.8 * DAY || step > 1.5 * DAY) return bars;                         // hours, weeks and months are left alone
  const dated = bars.map(b => ({...b, time: b.time % DAY === LONDON_SUMMER_MIDNIGHT ? b.time + 3600 : b.time}));
  const last = bars.length - 1, seen = [0], flat = [0];                          // running counts of bars with a range, and of those without a body
  for (let i = 0; i < last; i++) {
    const b = bars[i], ranged = b.high > b.low;
    seen.push(seen[i] + (ranged ? 1 : 0));
    flat.push(flat[i] + (ranged && Math.abs(b.close - b.open) <= 0.1 * (b.high - b.low) ? 1 : 0));
  }
  for (let i = 0; i < last; i++) {
    const from = Math.max(0, i - 30), to = Math.min(last, i + 31), near = seen[to] - seen[from];
    if (near < 5 || flat[to] - flat[from] < 0.8 * near) continue;                 // the sixty days around it close where they close
    const b = dated[i], next = dated[i + 1];
    if (next.time - b.time > 4 * DAY || !(next.open > 0)) continue;
    dated[i] = {...b, close: next.open, high: Math.max(b.high, next.open), low: Math.min(b.low, next.open)};
  }
  return dated;
}

/* Sydney and Wellington open on the evening before in UTC, so their Monday read as a Sunday (^NZ50: 1,116 weekend days on file).
 * A daily bar whose UTC date is not its own market's date is stamped on that date. Pure. */
function pacificDays(bars, zone) {
  const steps = bars.slice(-60).map((b, i, a) => (i ? b.time - a[i - 1].time : DAY)).sort((a, b) => a - b);
  if (steps[steps.length >> 1] < 0.8 * DAY) return bars;                         // hours keep their hour
  const local = new Intl.DateTimeFormat('en-CA', {timeZone: zone, year: 'numeric', month: '2-digit', day: '2-digit'});
  return bars.map(b => {
    const day = Date.parse(local.format(new Date(b.time * 1000))) / 1000;
    return day === Math.floor(b.time / DAY) * DAY ? b : {...b, time: day};
  });
}

/* Yahoo's daily bars as the market dates and closes them. meta: the answer's own description of the symbol. */
export function ownDays(bars, meta) {
  if (!Array.isArray(bars) || bars.length < 2 || !meta) return bars;
  if (/=X$/i.test(String(meta.symbol || ''))) return currencyDays(bars);
  const zone = String(meta.exchangeTimezoneName || '');
  return /^(Australia|Pacific)\/[A-Za-z_]+$/.test(zone) ? pacificDays(bars, zone) : bars;
}
