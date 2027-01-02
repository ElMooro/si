// The crisis alarm (Khalid, 2027-01-02: "never suggest buying a stock or etf whdn Dxy rising in Coppock ... flash red crisis and to suggest to go
// all inncash immediately"). The level, its freshness and its past days are the site's own (jh-crisis-alarm.js), handed in, so the phone and the site
// can't differ. Pure; tested in test/alarm.test.mjs. It never sends a notification.
export const DOC = 'data/crisis-alarm.json', GATE = 'data/copp-gate.json';
const NAME = ['Calm', 'Warning', 'Major warning', 'RED CRISIS'], DO = ['', 'No stock or ETF buys', 'No stock or ETF buys', 'Go all in cash now'], TONE = ['#6fb1ff', '#ffc14d', '#ff8a52', '#ffffff'];
const MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'], day = (d) => (d ? `${MON[+d.slice(5, 7) - 1]} ${+d.slice(8, 10)}, ${d.slice(0, 4)}` : '');
const SAYS = { rising: 'rising', falling: 'not rising', missing: 'no reading', spike: 'spiking', calendar: 'calendar jump', calm: 'calm' }, SHORT = { dollar: 'Dollar', ccc: 'CCC', repo: 'SOFR' };
export function read(core, d, g, now = Date.now()) {
  const L = core.state(d, now).level, x = g && g.market && g.market.spx, spx = x && x.s ? { n: 'S&P 500', s: x.s === 'f' ? 'falling' : 'rising', bad: x.s === 'f' } : null;
  const inputs = [...(spx ? [spx] : []), ...((d && d.readings) || []).map((r) => ({ n: SHORT[r.id] || r.name, s: SAYS[r.state] || r.state, bad: !!r.bad }))];
  if (L == null) return { level: null, red: false, name: 'Crisis alarm: no fresh reading', act: 'Buys stay closed until it is back', since: '', tone: '#9aa3b2', inputs };
  const shut = L === 0 && spx && spx.bad ? 'Buys closed by the S&P 500’s own Copp' : DO[L];
  return { level: L, red: L === 3, name: L ? NAME[L] : 'Crisis alarm: calm', act: shut, since: d.since ? `since ${day(d.since)}` : '', tone: TONE[L], cash: L === 3 ? d.cash : '', inputs };
}
// Stocks and funds are what his rule is about; coins, futures, currencies and indexes are not.
export const covers = (sym) => !/^\^|=[FX]$|-USD$|\.NYB$/.test(String(sym || ''));
