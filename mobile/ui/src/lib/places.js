// Where everything is: the name, its picture, and how it opens (a tab with its page chosen, or a page of the system inside the app).
// Pure, tested in test/live.test.mjs.
const mkt = (mktPane) => ({ tab: 'mkt', keep: { mktPane } }), num = (numPane) => ({ tab: 'num', keep: { numPane } }), map = (mapKind) => ({ tab: 'maps', keep: { mapKind } });
export const GROUPS = [
  ['Markets', 'blue', [
    { n: 'What’s hot', i: 'hot', k: 'hottest themes stocks etfs inflows outflows mentions reddit news talked about', ...mkt('hot') }, { n: 'Crisis alarm', i: 'siren', k: 'red cash warning dollar dxy ccc sofr repo spike copp coppock black swan', page: '/crisis-alarm.html' }, { n: 'Movers', i: 'moves', k: 'gainers losers most traded unusual volume', ...mkt('movers') }, { n: 'World', i: 'globe', k: 'countries global stock markets', ...mkt('world') }, { n: 'Asset classes', i: 'money', k: 'bonds gold performance', ...mkt('assets') },
    { n: 'In a fall', i: 'down', k: 'crash holding up dumping hide', ...mkt('fall') }, { n: 'Fallen giants', i: 'giant', k: 'biggest declines all time low high squeeze bollinger double bottom 250 week average p/e peg orders', ...mkt('giants') }, { n: 'Khalid engine', i: 'line', k: 'best setup tight base bollinger accumulation breakout retest double bottom', page: '/khalid.html#bases' }, { n: 'Stocks', i: 'trophy', k: 'p/e dividends short earnings ranks', ...mkt('stocks') }, { n: 'ETFs', i: 'filter', k: 'funds', ...mkt('etfs') },
    { n: 'Crypto', i: 'star', k: 'bitcoin ether coins fear greed', ...mkt('coins') }, { n: 'Money flows', i: 'whale', k: 'inflows outflows institutions insiders managers', ...mkt('flows') }, { n: 'Rare moves', i: 'siren', k: 'unusual activity', tab: 'moves', keep: {} }, { n: 'Chart', i: 'chart', k: 'graph', tab: 'chart', keep: {} }]],
  ['Compare and maps', 'pink', [
    { n: 'Compare graphs', i: 'vs', k: 'two three charts together', page: '/compare-graphs.html' }, { n: 'World map', i: 'globe', k: 'macro map time slider inflation rates debt', page: '/macro-maps.html' }, { n: 'S&P 500 map', i: 'heat', k: 'heatmap', ...map('stocks') },
    { n: 'Sector map', i: 'heat', k: 'heatmap industries', ...map('sectors') }, { n: 'Theme map', i: 'heat', k: 'heatmap themes', ...map('themes') }, { n: 'Pictures', i: 'ind', k: 'visuals charts engines liquidity risk recession inflation insiders', ...map('pics') }, { n: 'Crypto map', i: 'heat', k: 'heatmap coins bitcoin', ...map('crypto') }]],
  ['Rates and the Fed', 'violet', [
    { n: 'Yields', i: 'curve', k: 'treasury yields curve', tab: 'mkt', keep: { mktPane: 'tsy', tsyPane: 'yields' } }, { n: 'Auctions', i: 'flag', k: 'treasury auctions', tab: 'mkt', keep: { mktPane: 'tsy', tsyPane: 'auctions' } }, { n: 'Money markets', i: 'cash', k: 'treasury bills commercial paper money funds cash short rates libor', ...num('cash') }, { n: 'Repo and SOFR', i: 'repo', k: 'reverse repo overnight spikes', ...num('repo') },
    { n: 'Fed lending', i: 'lend', k: 'discount window swaps emergency', ...num('lend') }, { n: 'Fed buying', i: 'bank', k: 'treasury purchases buybacks', ...num('buy') }, { n: 'QE and QT', i: 'bank', k: 'quantitative easing tightening fed balance sheet next qe 30 year yield dumping', page: '/qe-qt.html' }, { n: 'Fed holdings', i: 'scale', k: 'securities held outright soma', ...num('held') },
    { n: 'Fed balance', i: 'scale', k: 'balance sheet liquidity', ...num('fed') }, { n: 'Liquidity turn', i: 'curve', k: 'us liquidity reversal corporate yields hqm copp coppock signal', page: '/liquidity.html#liquidity-turn' }, { n: 'ICE BofA bonds', i: 'line', k: 'junk spread credit high yield', ...mkt('credit') }]],
  ['The economy and the week', 'green', [
    { n: 'Calendar', i: 'cal', k: 'economic releases events', tab: 'cal', keep: {} }, { n: 'Week ahead', i: 'cal', k: 'earnings dividends listings splits calendar ipo', page: '/market-calendar.html' }, { n: 'Economies', i: 'globe', k: 'growth inflation unemployment countries', ...mkt('econ') },
    { n: 'Key numbers', i: 'num', k: 'inflation jobs net liquidity', ...num('key') }, { n: 'S&P 500 signs', i: 'scale', k: 'direction predict positioning dealers gamma', ...num('signs') }, { n: 'Daily calls', i: 'read', k: 'what the system says crisis score risk', ...num('calls') }, { n: 'News', i: 'news', k: 'headlines', tab: 'news', keep: {} }]],
  ['Yours', 'gold', [
    { n: 'Watchlists', i: 'star', k: 'lists colors red tags', own: 'lists' }, { n: 'Journal', i: 'pen', k: 'trading journal trades log', own: 'journal' }, { n: 'Post to X', i: 'xpost', k: 'share chart tweet', tab: 'share', keep: { sharePane: 'ready' } },
    { n: 'Fund screener', i: 'filter', k: 'etf screener', page: '/fund-screener.html' }, { n: 'Signal screener', i: 'ind', k: 'indicator screener rsi', page: '/indicator-screener.html' }, { n: 'News flow', i: 'news', k: 'news by ticker', page: '/news-flow.html' }, { n: 'Filing words', i: 'news', k: 'sec filings earnings calls recession layoffs tariffs ai word trends', page: '/filing-words.html' },
    { n: 'My AI', i: 'model', k: 'ai model', page: '/ai-progress.html' }, { n: 'Coding AI', i: 'code', k: 'ai coding', page: '/ai-progress.html#code' }]],
];
export const PLACES = GROUPS.flatMap((g) => g[2]);
// Every word he typed starts a word of the screen's name or of what stands on it; the name counts more.
export function findPlace(q, most = 4) {
  const w = String(q || '').toLowerCase().split(/\s+/).filter(Boolean); if (!w.length || w.join('').length < 2) return [];
  const starts = (text, x) => text.split(/[\s/]+/).some((y) => y.startsWith(x)), score = (p) => { const n = p.n.toLowerCase(), k = n + ' ' + (p.k || ''); return n === w.join(' ') ? 3 : w.every((x) => starts(n, x)) ? 2 : w.join('').length > 2 && w.every((x) => starts(k, x)) ? 1 : 0; };
  return PLACES.map((p, i) => [score(p), i, p]).filter((x) => x[0]).sort((a, b) => b[0] - a[0] || a[1] - b[1]).slice(0, most).map((x) => x[2]);
}
