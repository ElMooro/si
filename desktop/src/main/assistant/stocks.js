'use strict';
// The companies and funds a question names, by ticker or by name. list: the search box's own ([ticker, name, 's' or 'f', group, size, ...], largest first).
const NOT = new Set('I A AI US USA UK EU CPI PPI PCE GDP FED ETF ETFS IT ALL ON BE ARE NOW CEO CFO PE EPS YTD QE QT IMF ECB BOJ BOE SNB PBOC IPO SEC USD EUR JPY GBP CNY OR AND THE FOR IS IN AT TO OF BY UP DO GO SO AN AS IF MY ME WE HE IT\'S OK PM AM ET CT TV PC DC NY LA FOMC SOFR RRP TGA MOVE VIX DXY SPX NDX COT GLD WTI HY IG CDS MBS REIT ATH FTD CAN HAS WHO HOW WHY OUT ANY BIG SEE NEW ONE TWO LOW HIGH BUY SELL HOLD GOOD BEST REAL RISK CASH DATA NEXT LAST WELL OPEN FUN KEY NICE EVER VERY JUST LIKE SHOW TELL GIVE LIST LOVE NEED WANT MAKE CORN OIL GAS'.split(' '));
const COMMON = new Set('target visa gap general first american national united bank best block square match unity progressive public service southern central western international global world energy power capital financial health life home data digital smart super royal alliance liberty sun star crown fair ball block chase trade desk key news royalty dollar gold silver oil gas water ford_ range host duke stock market index fund futures federal reserve treasury credit cash risk apollo arch summit delta corning constellation principal prudential citizens regions discover extra simon realty public storage emerging emerson lead leading leaders growth value strategy block chain bitcoin ether china japan korea india europe canadian canada brazil south north texas new york old the ares carrier booking intuitive edison illinois copart paychex cloud bill'.split(' '));
const clean = (n) => String(n || '').toLowerCase().replace(/\.com\b/g, '').replace(/\(.*?\)/g, ' ').replace(/&/g, ' and ').replace(/[.,'’/]/g, '').replace(/\b(?:incorporated|inc|corporation|corp|company|co|ltd|limited|plc|nv|sa|ag|se|lp|llc|holdings?|group|class [a-c]|cl [a-c]|common stock|ordinary shares|adr|ads|the|trust|and co|technologies|technology|platforms|com)\b/g, ' ').replace(/\s+/g, ' ').trim();
const NICK = { google: 'GOOGL', alphabet: 'GOOGL', facebook: 'META', microstrategy: 'MSTR', berkshire: 'BRK-B', jpmorgan: 'JPM', 'jp morgan': 'JPM', 'bank of america': 'BAC', 'goldman sachs': 'GS', goldman: 'GS', 'morgan stanley': 'MS', citi: 'C', citigroup: 'C', 'wells fargo': 'WFC', disney: 'DIS', 'coca cola': 'KO', coke: 'KO', pepsi: 'PEP', exxon: 'XOM', tsmc: 'TSM', 'taiwan semiconductor': 'TSM', 'eli lilly': 'LLY', lilly: 'LLY', 'home depot': 'HD', mcdonalds: 'MCD', amd: 'AMD', ibm: 'IBM', 'general motors': 'GM', ford: 'F', boeing: 'BA', caterpillar: 'CAT', walmart: 'WMT', costco: 'COST', nike: 'NKE', starbucks: 'SBUX', palantir: 'PLTR', coinbase: 'COIN', robinhood: 'HOOD', 'super micro': 'SMCI', visa: 'V', target: 'TGT', 'gold miners': 'GDX', semiconductors_: 'SMH' };
class Stocks {
  constructor(list = () => []) { this.list = list; }
  index() {
    const L = this.list() || []; if (this.of === L) return; this.of = L; this.by = new Map(L.map((r) => [r[0], r])); this.name = new Map(); const first = new Map(); let n = 0;
    for (const r of L) { if (r[2] !== 's') continue; if (++n > 2500) break; const c = clean(r[1]); if (!c) continue; if (!this.name.has(c) && (c.length > 3 && !COMMON.has(c))) this.name.set(c, r[0]); const w = c.split(' ')[0]; if (n <= 500 && w.length > 3 && !COMMON.has(w)) first.set(w, first.has(w) ? null : r[0]); }
    for (const [w, t] of first) if (t && !this.name.has(w)) this.name.set(w, t);
    for (const [w, t] of Object.entries(NICK)) if (this.by.has(t) || t === 'BRK-B') this.name.set(w, t);
  }
  // -> [[ticker, name, ...]] in the order they are named
  find(q, most = 3) {
    this.index(); const out = [], put = (t, at) => { const r = this.by.get(t); if (r && !out.some((x) => x[1][0] === t)) out.push([at, r]); };
    for (const m of q.matchAll(/(\$)?\b([A-Z]{1,5}(?:[.-][A-B])?)\b/g)) if (m[1] || (!NOT.has(m[2]) && (m[2].length > 1 || /\bstock|shares?|ticker\b/i.test(q)) && q !== q.toUpperCase())) put(m[2].replace('.', '-'), m.index);
    const W = q.toLowerCase().replace(/[’']s\b/g, '').replace(/[.,?!'’:;()"]/g, ' ').replace(/&/g, ' and ').split(/\s+/).filter(Boolean);
    for (let i = 0; i < W.length; i++) for (let n = Math.min(4, W.length - i); n > 0; n--) { const t = this.name.get(W.slice(i, i + n).join(' ')); if (t && !(t === 'TGT' && !/\btarget(?:'s)? (?:stock|shares|corp|earnings)|\bTarget\b/.test(q)) && !(t === 'V' && !/\bVisa\b/.test(q)) && !(t === 'F' && !/\bFord\b/i.test(q))) { put(t, 1000 + i); i += n - 1; break; } }
    return out.sort((a, b) => a[0] - b[0]).slice(0, most).map((x) => x[1]);
  }
}
module.exports = { Stocks, clean };
