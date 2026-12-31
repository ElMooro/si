/* 2026-12-31: Yahoo answers a question for one to five days of any future (GC=F, CL=F, SI=F, HG=F, NG=F ...) with the symbol's own
 * description and not one bar, while a month of the same symbol is complete (ops 17916, 17917). The price alerts of the phone and
 * the Windows app and their tab prices ask for five days, so an alert on gold or oil could never go off. When a symbol Yahoo knows
 * comes back empty over a few days, a month is asked and its last days are the answer. An unknown symbol is not asked twice. */
export async function shortRange(data, bars, range, month) {
  const days = /^([1-5])d$/.exec(range || '');
  if (!days || bars.length || !data?.chart?.result?.[0]?.meta) return bars;
  const all = await month().catch(() => []);
  return Array.isArray(all) ? all.slice(-days[1]) : bars;
}
