// The words and sums of the Crypto page (data/crypto-desk.json and crypto-etf-flows.json, made by the crypto engines every day). Pure,
// tested in test/coins.test.mjs.
export const DESK = 'data/crypto-desk.json', FLOWS = 'data/crypto-etf-flows.json';
export const SPANS = [['d1', '1D'], ['d7', '1W'], ['m1', '1M'], ['y1', '1Y']];
export const SAID = { d1: 'on the day', d7: 'in a week', m1: 'in a month', y1: 'in a year' };
export const pc = (v) => (typeof v === 'number' && isFinite(v) ? v * 100 : null);
// The sentence of a tool as its engine wrote it, with a real minus and no "minus nothing".
export const plain = (s) => String(s || '').replace(/[-−]0(\.0+)?(?=%)/g, '0$1').replace(/(^|[\s(])-(?=[$\d])/g, '$1−').replace(/([+−])(\d{4,})\b/g, (_, a, n) => a + (+n).toLocaleString('en-US')).replace(/\.$/, '');
export const groups = (d) => [...new Set(((d && d.tools) || []).map((t) => t.g))];
// Fear and greed in a word.
export const mood = (v) => (v == null ? '' : v <= 25 ? 'Extreme fear' : v <= 45 ? 'Fear' : v < 55 ? 'Neither' : v < 75 ? 'Greed' : 'Extreme greed');
// Money into the US Bitcoin and Ether funds, in $ millions: a day, a week, thirty trading days, since they began.
export const flows = (f) => [['btc_etf', 'Bitcoin funds', 'BTC-USD'], ['eth_etf', 'Ether funds', 'ETH-USD']].filter(([k]) => f && f[k]).map(([k, n, sym]) => { const x = f[k], m = (v) => (typeof v === 'number' ? v / 1e6 : null); return { n, sym, d: m(x.flow_today_usd), w: m(x.cum_5d_usd), m: m(x.cum_30d_usd), all: m(x.cum_since_launch_usd), day: x.last_date, rank: x.cum_30d_pctile }; });
