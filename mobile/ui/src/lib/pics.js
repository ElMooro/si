// The best pictures of the system, one per engine (Khalid, 2027-01-01: "add through out my system all the visuals that would improve its
// different engines and pages"): the site's own picture kit (jh-engine-view.js and its jh-ev-*.js files) draws them from the engines' own
// documents; the phone only lays them out. Chosen and named here; tested in test/pics.test.mjs.

export const SHELF = [
  ['now', 'Market', [['regime-verdict', 'Market regime'], ['combined-score', 'Every market scored'], ['market-internals', 'Under the surface'], ['highs-lows', 'New highs and lows'], ['systematic-flows', 'What trend funds must do'], ['factor-returns', 'Styles that work'], ['sentiment', 'Mood']]],
  ['risk', 'Risk', [['market-extremes', 'How extreme things are'], ['ciss', 'Euro area stress'], ['financial-conditions', 'Financial conditions'], ['vix-curve', 'The fear curve'], ['tail-risk', 'Tail risk'], ['blackswan-watch', 'Black swan watch'], ['epu', 'Policy uncertainty']]],
  ['money', 'Money', [['global-liquidity', 'Global liquidity'], ['funding-plumbing', 'Funding markets'], ['primary-dealers', 'What dealers hold'], ['cross-asset-flow', 'Money between markets'], ['sector-flow', 'Money by sector'], ['treasury-buyers', 'Who buys Treasuries']]],
  ['rates', 'Rates', [['fedwatch', 'The next Fed meetings'], ['yield-curve', 'The yield curve'], ['term-premium', 'Pay for lending long'], ['credit-desk', 'Credit spreads'], ['forwards', 'Where rates may go'], ['central-banks', 'Central banks']]],
  ['econ', 'Economy', [['inflation', 'Inflation'], ['jobs', 'Jobs'], ['consumer-pulse', 'Consumers'], ['industry-cycle', 'Industries in their cycle'], ['global-recession', 'Recession odds'], ['freight-pulse', 'Freight'], ['forward-orders', 'Orders ahead']]],
  ['stocks', 'Stocks', [['valuations-macro', 'How dear stocks are'], ['industry-rotation', 'Industries in turn'], ['insider-buys', 'Insiders buying'], ['buybacks', 'Buybacks'], ['short-interest-research', 'Most sold short'], ['leaders', 'Industry leaders']]],
  ['world', 'World', [['world-growth', 'Growth by country'], ['world-inflation', 'Inflation by country'], ['fx-value', 'Cheap and dear currencies'], ['credit-cycle', 'Credit cycle'], ['tariffs', 'Tariffs'], ['commodities/index', 'Commodities'], ['crops', 'Crops']]],
  ['coins', 'Crypto', [['crypto-cycle', 'Where the cycle stands'], ['crypto-stocks', 'Crypto stocks'], ['stablecoin-flow', 'Money in stablecoins'], ['crypto-fees', 'Who earns fees'], ['crypto-strategies', 'Strategies tested']]],
];
// Which of the kit's files holds a page's picture, as the kit's own table of files says it.
export const bundle = (src, key) => (src.match(new RegExp(`\\b${key}: ["']/(jh-ev-[a-z]+\\.js)`)) || [])[1] || null;
// FRED: and YF: are read the way the kit reads them; everything else is an engine's document.
export const obs = (d) => (d && d.bars ? d.bars.map((b) => [new Date(b.time * 1000).toISOString().slice(0, 10), +b.close]) : ((d && d.obs) || []).map((o) => (Array.isArray(o) ? [o[0], +o[1]] : [o.date, +o.value]))).filter((p) => isFinite(p[1]) && p[1] !== null);
// "Data from Dec 31", and whether that is older than it should be.
export function age(K, v, now = Date.now()) { const t = K.ms(v.asOf); if (!v.asOf || !isFinite(t)) return null; const n = Math.floor((now - t) / 864e5); return { say: K.nice(v.asOf), old: n > (v.sla || 5) ? n : 0 }; }
// The kit speaks to a mouse; here it is a finger.
export const touch = (html) => html.replace(/\bHover any\b/g, 'Press any').replace(/\bHover for\b/g, 'Press one for').replace(/\bshown on hover\b/g, 'shown when pressed');
