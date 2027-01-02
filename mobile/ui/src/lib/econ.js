// The economic calendar's own arithmetic: rows as the provider sends them -> releases a person can read. No screen in here.

export const TZ = 'America/Chicago';
const f = (o) => new Intl.DateTimeFormat('en-US', { timeZone: TZ, ...o });
const DAYKEY = new Intl.DateTimeFormat('en-CA', { timeZone: TZ, year: 'numeric', month: '2-digit', day: '2-digit' }), HM = f({ hour: 'numeric', minute: '2-digit' }), LONG = f({ weekday: 'long', month: 'long', day: 'numeric' }), SHORT = f({ weekday: 'short', month: 'short', day: 'numeric' });
export const dayKey = (ms) => DAYKEY.format(ms);
export const hour = (ms) => HM.format(ms);
export const noon = (key) => Date.parse(key + 'T18:00:00Z');                       // a moment safely inside that day in Chicago
export const longDay = (key) => LONG.format(noon(key));
export const shortDay = (ms) => SHORT.format(ms);
export const dayWord = (key, now) => { const d = Math.round((noon(key) - noon(dayKey(now))) / 86400000); return d === 0 ? 'Today' : d === 1 ? 'Tomorrow' : d === -1 ? 'Yesterday' : ''; };

/* what each release is. m: how to read a figure above the forecast: good, hot (prices), bad (worse), flat (neither). q: the rows shown first */
const G = [
  ['cftc', /^cftc /i, 'Futures positions', 'How large traders are placed in oil, gold and stock futures, from the futures regulator. It covers positions up to Tuesday and comes out on Friday.', 'flat', [], 0],
  ['clev', /cleveland cpi/i, 'Cleveland Fed median prices', 'The price change in the middle of the whole basket, so one wild item does not move it.', 'hot', [], 0],
  ['jobs', /non ?-?farm (payrolls)|government payrolls|manufacturing payrolls|nonfarm payrolls|unemployment rate|hourly earnings|participation rate|weekly hours/i, 'Jobs report', 'How many jobs US employers added last month, the unemployment rate and pay. It usually moves stocks, bonds and the dollar more than any other report.', 'good', [/^non ?-?farm payrolls$/i, /^unemployment rate$/i, /hourly earnings mom/i, /hourly earnings yoy/i], 1],
  ['adp', /^adp /i, 'ADP private jobs', 'A payroll company\'s own count of private jobs. It comes out just before the official jobs report and often differs from it.', 'good', [], 1],
  ['claims', /jobless claims/i, 'Weekly jobless claims', 'How many people asked for unemployment pay for the first time last week. A steady rise is one of the earliest signs of a weaker economy.', 'bad', [/^initial/i, /^continuing/i, /4-week/i], 1],
  ['jolts', /jolts|job openings/i, 'Job openings', 'How many jobs employers want to fill. Fewer openings mean companies are hiring less.', 'good', [/job openings/i, /quits/i], 1],
  ['layoffs', /challenger/i, 'Announced layoffs', 'Job cuts that companies announced during the month, counted by Challenger, Gray & Christmas.', 'bad', [], 1],
  ['cpi', /\bcpi\b|^(core )?inflation rate|consumer price index/i, 'Consumer prices (CPI)', 'What households pay for goods and services. Core leaves out food and energy. Hotter figures make the Fed slower to cut rates.', 'hot', [/^inflation rate yoy|^cpi yoy/i, /^core inflation rate yoy/i, /^core inflation rate mom/i, /^inflation rate mom/i], 1],
  ['pce', /\bpce\b|personal (income|spending|consumption)/i, 'Income, spending and PCE prices', 'What people earned and spent, and the price measure the Fed aims at: 2% a year. Core leaves out food and energy.', 'hot', [/^core pce price index yoy/i, /^core pce price index mom/i, /^personal spending/i, /^personal income/i], 1],
  ['ppi', /\bppi\b|producer price/i, 'Producer prices (PPI)', 'What companies charge before goods reach shops. It can hint at where consumer prices go next.', 'hot', [/^ppi mom|^producer price.* mom/i, /^core (ppi|producer).* mom/i, /^ppi yoy|^producer price.* yoy/i], 1],
  ['trprice', /(import|export) prices/i, 'Import and export prices', 'What US buyers pay for foreign goods and what foreign buyers pay for US goods.', 'hot', [/^import prices mom/i, /^export prices mom/i], 0],
  ['gdpnow', /gdpnow/i, 'Atlanta Fed growth estimate', 'The Atlanta Fed\'s running estimate of this quarter\'s growth, renewed after each large report.', 'good', [], 0],
  ['gdp', /\bgdp\b|corporate profits|real consumer spending/i, 'Economic growth (GDP)', 'How fast the whole economy grew, as a yearly rate. Each quarter is published three times as fuller figures come in.', 'good', [/^gdp growth rate qoq/i, /^gdp price index/i, /corporate profits/i], 1],
  ['retail', /retail sales/i, 'Retail sales', 'What people spent in shops, online and in restaurants. Shoppers are the largest part of the US economy.', 'good', [/^retail sales mom/i, /ex autos/i, /control group/i, /^retail sales yoy/i], 1],
  ['minutes', /fomc minutes|fed minutes/i, 'Fed minutes', 'The notes of the Fed\'s last meeting, three weeks later: who worried about prices, who about jobs, and what would change their mind.', 'flat', [], 1],
  ['fed', /fed(eral reserve)? interest rate|interest rate decision|fomc (economic )?projections|fomc statement|press conference|interest rate projection|loan prime rate|mpc vote| vote (cut|hike|unchanged)|deposit facility|main refinancing|marginal lending/i, 'Interest rate decision', 'The central bank sets its main interest rate. The wording and the forecasts often matter more than the rate itself.', 'flat', [/interest rate decision|prime rate 1y/i, /projection - current/i, /projection - 1st/i, /projection - 2nd/i, /vote/i], 1],
  ['beige', /beige book/i, 'Beige book', 'What businesses across the 12 Fed districts told the Fed about sales, hiring and prices.', 'flat', [], 0],
  ['speech', /speech|testimony|speaks/i, 'Central bank speaker', 'A policymaker speaks. Markets listen for hints about the next rate decision.', 'flat', [], 0],
  ['ismm', /ism manufacturing/i, 'ISM factory survey', 'Factory managers say whether business is better or worse. Above 50 means growing, below 50 shrinking.', 'good', [/manufacturing pmi/i, /new orders/i, /prices/i, /employment/i], 1],
  ['isms', /ism (services|non-manufacturing)/i, 'ISM services survey', 'Managers of banks, shops, hospitals and other services say whether business is better or worse. Above 50 means growing.', 'good', [/services pmi/i, /new orders/i, /prices/i, /employment/i], 1],
  ['pmi', /\bpmi\b/i, 'Business survey (PMI)', 'Purchasing managers say whether business is better or worse than last month. Above 50 means growing, below 50 shrinking.', 'good', [/composite/i, /manufacturing/i, /services/i], 1],
  ['regional', /(empire state|ny empire|philadelphia fed|philly fed|dallas fed|richmond fed|kansas|chicago fed)/i, 'Regional factory survey', 'A regional Fed bank asks local companies how business is going. Above zero means better.', 'good', [], 0],
  ['umich', /michigan/i, 'Consumer sentiment', 'The University of Michigan asks households how they feel about their money and what price rises they expect.', 'good', [/^michigan consumer sentiment/i, /5 year inflation/i, /inflation expectations/i], 1],
  ['conf', /consumer confidence/i, 'Consumer confidence', 'How households feel about jobs and the economy. Confident people spend more.', 'good', [], 1],
  ['durable', /durable goods/i, 'Durable goods orders', 'Orders for things that last three years or more, such as machines and planes. Orders without planes show the trend better.', 'good', [/^durable goods orders mom/i, /ex transp/i, /ex defense/i], 1],
  ['factory', /factory orders/i, 'Factory orders', 'All orders to US factories, durable or not.', 'good', [], 0],
  ['indpro', /industrial production|capacity utili|manufacturing production/i, 'Industrial production', 'How much factories, mines and power plants made, and how much of their capacity was busy.', 'good', [/^industrial production mom/i, /capacity/i, /manufacturing production/i], 0],
  ['starts', /housing starts|building permits/i, 'New homes started', 'Homes builders began and permits for the next ones. Building reacts early to interest rates.', 'good', [/^housing starts$/i, /^building permits( prel)?$/i], 1],
  ['newhome', /new home sales/i, 'New home sales', 'New houses sold during the month, as a yearly rate. They react quickly to mortgage rates.', 'good', [/^new home sales$/i], 1],
  ['oldhome', /existing home sales/i, 'Existing home sales', 'Lived-in homes sold during the month, as a yearly rate. Most US home sales are of this kind.', 'good', [/^existing home sales$/i], 1],
  ['pending', /pending home/i, 'Pending home sales', 'Homes with a signed contract that are not yet sold. It shows next month\'s sales early.', 'good', [], 0],
  ['homeprice', /case.?shiller|house price/i, 'Home prices', 'What homes sold for, two months back.', 'hot', [], 0],
  ['nahb', /nahb/i, 'Homebuilder confidence', 'How builders see sales. Above 50 means more see good conditions than poor ones.', 'good', [], 0],
  ['mortgage', /mortgage/i, 'Mortgage rate', 'The average rate on a 30-year home loan last week, and how many people applied.', 'flat', [], 0],
  ['trade', /trade balance|balance of trade|^exports|^imports/i, 'Trade balance', 'What the country sold abroad minus what it bought. A smaller deficit adds to growth.', 'good', [/^goods trade balance|^balance of trade/i, /^exports/i, /^imports/i], 1],
  ['current', /current account/i, 'Current account', 'Trade plus income and transfers with the rest of the world.', 'good', [], 0],
  ['inv', /inventories/i, 'Inventories', 'Goods waiting in warehouses and shops. A fast rise can mean that sales are slowing.', 'flat', [], 0],
  ['oil', /crude oil stock|gasoline stock|distillate|cushing|natural gas stock|refinery|heating oil stock/i, 'Oil and gas stocks', 'How much oil, gasoline or gas was added to storage last week. A large rise usually weighs on the price.', 'flat', [/^eia crude/i, /^eia gasoline/i], 0],
  ['auction', /auction/i, 'Treasury auction', 'The government borrows. The figure is the yield buyers asked for.', 'flat', [], 0],
  ['budget', /budget/i, 'Federal budget', 'What the government took in minus what it spent during the month.', 'good', [], 0],
  ['tic', /tic flows|capital flows/i, 'Foreign buying of US assets', 'How much foreigners bought or sold of US stocks and bonds, two months back.', 'good', [], 0],
  ['leading', /leading (economic )?index/i, 'Leading index', 'Ten early signs of where the economy goes, in one number.', 'good', [], 0],
  ['national', /national activity/i, 'Chicago Fed activity index', '85 figures in one. Zero means growth at its usual pace, below zero slower.', 'good', [], 0],
  ['cost', /employment cost|unit labou?r cost/i, 'Labor costs', 'What an hour of work costs employers. The Fed watches it for lasting inflation.', 'hot', [/employment cost/i], 1],
  ['prod', /productivity/i, 'Productivity', 'How much a worker makes in an hour.', 'good', [], 0],
  ['balance', /balance sheet/i, 'Fed balance sheet', 'What the Fed owns, mostly Treasury and mortgage bonds.', 'flat', [], 0],
];
const NAME = [[/^non ?-?farm payrolls private$/i, 'Private jobs added'], [/^non ?-?farm payrolls$/i, 'Jobs added'], [/^nonfarm payrolls private$/i, 'Private jobs added'], [/^government payrolls$/i, 'Government jobs'], [/^manufacturing payrolls$/i, 'Factory jobs'], [/^u-6/i, 'Wider unemployment (U-6)'], [/^average hourly earnings/i, 'Hourly pay'], [/^initial jobless claims/i, 'New claims'], [/^continuing jobless claims/i, 'Still claiming'], [/^jobless claims 4-week average/i, 'Average of 4 weeks'],
  [/^core inflation rate/i, 'Core prices'], [/^inflation rate/i, 'Prices'], [/^core pce price index/i, 'Core PCE prices'], [/^pce price index/i, 'PCE prices'], [/^gdp growth rate/i, 'Growth'], [/^gdp price index/i, 'Prices in GDP'], [/^jolts /i, ''], [/^adp employment change$/i, 'Private jobs added'], [/^(boe|boj|ecb|pboc) interest rate decision/i, 'Interest rate'], [/^interest rate decision/i, 'Interest rate'], [/^interest rate projection - current/i, 'Fed\'s forecast, this year'], [/^interest rate projection - 1st yr/i, 'Fed\'s forecast, next year'], [/^interest rate projection - 2nd yr/i, 'Fed\'s forecast, in 2 years'], [/^interest rate projection - 3rd yr/i, 'Fed\'s forecast, in 3 years'], [/^interest rate projection - longer/i, 'Fed\'s forecast, long run'], [/^boe mpc vote (\w+)/i, (_, w) => ({ cut: 'Votes to cut', hike: 'Votes to raise', unchanged: 'Votes to hold' }[w.toLowerCase()] || 'Votes')], [/^cb consumer/i, 'Consumer'], [/^michigan consumer/i, 'Consumer'], [/^michigan /i, ''], [/^s&p\/case-shiller home price/i, 'Home prices, 20 cities'], [/^ism (manufacturing|services|non-manufacturing) (pmi)?/i, (_, a, b) => (b ? 'Overall' : '')], [/^producer price index/i, 'Producer prices'], [/^core ppi/i, 'Core producer prices'], [/^mba /i, ''], [/^cpi s\.?a/i, 'Price index'], [/^cpi$/i, 'Price index, unadjusted'], [/^fed interest rate decision/i, 'Fed funds rate'], [/ex transp(ortation)?/i, 'without planes and cars'], [/ex defense/i, 'without defense'], [/^cftc (.*?) speculative net positions/i, '$1'], [/^eia (.*?) stocks change/i, '$1'], [/^api (.*?) stock change/i, '$1, industry count'], [/^participation rate/i, 'People in work or looking']];
const PROPER = /^(Fed|Treasury|Chicago|Dallas|Richmond|Kansas|Philadelphia|Atlanta|Cleveland|York|State|Empire|Cushing|Beige|Challenger|Redbook|Hughes|Shiller|Trump|Hole|Global|Barkin|Tokyo|Tankan|Caixin|Ifo|Halifax|Nationwide|Gov)/;
export function label(raw) {
  let s = String(raw).replace(/\s*\([^)]*\)\s*$/, '').trim(), per = '';
  s = s.replace(/\s+(MoM|YoY|QoQ)\b/i, (_, p) => { per = { mom: ', month', yoy: ', year', qoq: ', quarter' }[p.toLowerCase()]; return ''; });
  for (const [re, to] of NAME) if (re.test(s)) { s = s.replace(re, to); break; }
  s = s.replace(/\bex\b/i, 'without').replace(/\bindex$/i, '').replace(/\s+/g, ' ').trim().split(' ').map((w, i) => (i && !/[A-Z].*[A-Z]|\d|&/.test(w) && !PROPER.test(w) ? w.toLowerCase() : w)).join(' ') || 'Index';
  return s.charAt(0).toUpperCase() + s.slice(1) + per;
}
export const periodOf = (raw) => { const m = /\(([^)]*)\)\s*$/.exec(String(raw)); if (!m) return ''; const w = /^([A-Z][a-z]{2})\/(\d{1,2})$/.exec(m[1]); return w ? `week to ${w[1]} ${+w[2]}` : /^(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)$/.test(m[1]) ? { Jan: 'January', Feb: 'February', Mar: 'March', Apr: 'April', May: 'May', Jun: 'June', Jul: 'July', Aug: 'August', Sep: 'September', Oct: 'October', Nov: 'November', Dec: 'December' }[m[1]] : m[1]; };

const n = (v) => (v === '' || v == null || !isFinite(+v) ? null : +v);
// One figure in billions beside another in trillions (seen on the goods trade balance) is brought to the same scale.
export const scaled = (v, ref) => { if (v == null || !v || !ref) return v; const k = Math.abs(ref / v); return k > 400 && k < 2500 ? v * 1000 : k > 1 / 2500 && k < 1 / 400 ? v / 1000 : v; };
export function show(v, unit) {
  if (v == null) return '';
  const a = Math.abs(v), d = a >= 100 ? 1 : 2, t = a.toFixed(d).replace(/\.?0+$/, ''), s = (v < 0 && +t !== 0 ? '−' : '');
  const big = unit === 'K' && a >= 1000 ? (a / 1000).toFixed(2).replace(/\.?0+$/, '') + 'M' : null;
  return s + (big || (+t).toLocaleString('en-US', { maximumFractionDigits: 2 }) + (unit === '%' ? '%' : ['K', 'M', 'B', 'T'].includes(unit) ? unit : ''));
}
const UNIT = [[/jobless claims/i, 'K'], [/(crude|gasoline|distillate|cushing).*stock/i, 'M'], [/exports|imports|balance of trade/i, 'B']];

// rows: [date time UTC, country, name, impact, before, expected, actual, unit]
export function events(rows) {
  const units = new Map(), base = (x) => x[1] + '|' + String(x[2]).replace(/\s*\([^)]*\)\s*$/, '');
  for (const x of rows) if (x[7]) units.set(base(x), x[7]);
  return rows.map((x) => {
    const [d, c, name, i] = x, bare = d.length < 16 || d.slice(11, 16) === '00:00', at = Date.parse(d.slice(0, 10) + 'T' + (bare ? '18:00' : d.slice(11, 16)) + ':00Z');
    let unit = x[7] || units.get(base(x)) || ''; if (!unit) for (const [re, u] of UNIT) if (re.test(name)) { unit = u; break; }
    const vote = / vote /i.test(` ${name} `), split = (v) => { const t = /^(\d+) of (\d+)$/.exec(String(v)); if (t) return [+t[1], +t[2]]; v = n(v); if (v == null || v < 0 || v > 99 || v % 1) return null; const m = v % 10; return m && Math.floor(v / 10) <= m ? [Math.floor(v / 10), m] : v === 0 ? [0, 9] : null; };
    if (vote) { const [p, e, a] = [x[4], x[5], x[6]].map(split), w = (q) => (q ? `${q[0]} of ${q[1]}` : ''); return { at, bare, c, name, base: name, i, unit: '', p: p && p[0], e: e && e[0], a: a && a[0], said: [w(p), w(e), w(a)], g: 'fed', how: 'none' }; }
    const p = n(x[4]), mag = ['K', 'M', 'B', 'T'].includes(unit), e = mag ? scaled(n(x[5]), p) : n(x[5]), a = mag ? scaled(n(x[6]), p) : n(x[6]);
    const g = G.find((z) => z[1].test(name) && !(z[0] === 'regional' && /chicago fed/i.test(name)));
    return { at, bare, c, name, base: name.replace(/\s*\([^)]*\)\s*$/, ''), i, unit, p, e, a, g: g ? g[0] : '', how: how(name, g) };
  }).filter((x) => isFinite(x.at));
}
const how = (name, g) => (/pce price|prices in|price index|\bprices\b|hourly earnings|inflation expect/i.test(name) ? 'hot' : /unemployment rate|u-6/i.test(name) ? 'bad' : /personal (income|spending)/i.test(name) ? 'good' : /mortgage applic/i.test(name) ? 'good' : g ? g[4] : 'good');
// How the figure came in against the forecast: words and a colour.
export function against(x) {
  if (x.a == null || x.e == null || x.how === 'none') return null;
  const d = x.a - x.e, up = d > 0; if (Math.abs(d) < 1e-9) return { t: 'As expected', c: '', d: 0 };
  const w = { good: ['Better than expected', 'Weaker than expected'], hot: ['Hotter than expected', 'Cooler than expected'], bad: ['Worse than expected', 'Better than expected'], flat: ['More than expected', 'Less than expected'] }[x.how];
  return { t: w[up ? 0 : 1], c: x.how === 'flat' ? '' : (x.how === 'good') === up ? 'up' : 'dn', d };
}
export const WHERE = { US: 'US', EA: 'Euro area', DE: 'Germany', CN: 'China', GB: 'UK', JP: 'Japan', CA: 'Canada' };

// Rows of one report at one hour become one release: its main figures first, the rest one tap away.
export function releases(list, now = Date.now(), chartFor = () => null) {
  const by = new Map();
  for (const x of list) { const k = `${x.at}|${x.c}|${x.g || x.base}${['speech', 'regional', 'cftc'].includes(x.g) ? '|' + x.base : ''}`; if (!by.has(k)) by.set(k, []); by.get(k).push(x); }
  return [...by.entries()].map(([id, l]) => {
    const g = G.find((z) => z[0] === l[0].g), lead = g ? g[5] : [], rank = (x) => { const i = lead.findIndex((re) => re.test(x.base)); return i < 0 ? 50 - x.i : i; };
    l.sort((a, b) => rank(a) - rank(b) || b.i - a.i);
    l = l.filter((y, k) => l.findIndex((z) => label(z.name) === label(y.name)) === k);
    const i = Math.max(...l.map((x) => x.i)), x = l[0], key = i === 3 && (!g || g[6] === 1), abroad = x.c !== 'US';
    const title = !g ? label(x.name) : g[0] === 'speech' ? (/^(Fed|ECB|BoE|BoJ) (.*?) (speech|testimony)/i.test(x.base) ? x.base.replace(/^(\w+) (.*?) (speech|testimony).*$/i, (_, b, who, k) => `${b}: ${who.replace(/^Gov /, 'Governor ')} ${/test/i.test(k) ? 'testifies' : 'speaks'}`) : x.base) : g[0] === 'regional' ? x.base.replace(/ (manufacturing )?index$/i, '') + ' survey' : g[0] === 'fed' ? (/press conference/i.test(x.base) ? (abroad ? 'Central bank press conference' : 'Fed press conference') : x.c === 'US' ? 'Fed rate decision' : { EA: 'European Central Bank', GB: 'Bank of England', JP: 'Bank of Japan', CN: 'China' }[x.c] ? { EA: 'European Central Bank rate', GB: 'Bank of England rate', JP: 'Bank of Japan rate', CN: 'China\'s loan rate' }[x.c] : 'Interest rate decision') : g[0] === 'jobs' && abroad ? 'Unemployment and pay' : g[0] === 'cftc' ? 'Futures positions: ' + label(x.name) : g[2];
    const ch = chartFor({ event: x.base, country: x.c === 'EA' ? 'Euro Area' : x.c, type: 'ECON' });
    return { id, at: x.at, bare: x.bare, c: x.c, i, key, g: g ? g[0] : '', title, period: periodOf(x.name), what: !g ? '' : !abroad ? g[3] : g[0] === 'jobs' ? 'How many people are out of work, and how fast pay grows.' : g[3].replace(/the Fed(?! )/g, 'its central bank').replace(/the Fed /g, 'its central bank ').replace(/US employers|The University of Michigan asks households/g, 'employers'), rows: l, out: l.some((y) => y.a != null), late: !l.some((y) => y.a != null) && !x.bare && now > x.at + 120000 && l.some((y) => y.p != null || y.e != null), chart: ch ? ch.s : '', chartWhat: ch ? ch.what : '' };
  }).sort((a, b) => a.at - b.at || (b.c === 'US') - (a.c === 'US') || b.i - a.i || a.title.localeCompare(b.title));
}
export const FILTER = { key: (r) => r.c === 'US' && r.key, us: (r) => r.c === 'US', world: (r) => r.c !== 'US' && r.i >= 2 && r.g !== 'cftc' };
export const nextKey = (l, now = Date.now()) => l.find((r) => r.at > now - 60000 && FILTER.key(r) && !r.out) || null;
export function until(ms) { const m = Math.max(0, Math.round(ms / 60000)); return m < 1 ? 'now' : m < 60 ? `in ${m} min` : m < 24 * 60 ? `in ${Math.floor(m / 60)} h${m % 60 && m < 600 ? ` ${m % 60} min` : ''}` : `in ${Math.round(m / 1440)} day${Math.round(m / 1440) === 1 ? '' : 's'}`; }

// The daily engine's document in the same shape, for when the live calendar does not answer.
const BACKC = { 'Euro Area': 'EA', Germany: 'DE', China: 'CN', UK: 'GB', Japan: 'JP' };
export function fromDoc(d) {
  const l = [...((d && d.recent) || []), ...((d && d.upcoming) || [])];
  return l.map((e) => [`${e.date} ${e.time_utc || '00:00'}`, BACKC[e.country] || e.country, e.event, e.impact === 'HIGH' ? 3 : 2, ...(/ vote /i.test(` ${e.event} `) ? [e.raw_previous, e.raw_estimate, e.raw_actual] : [e.previous, e.consensus, e.actual]), e.unit]);
}
// The first screen's list under the next big release: today's US figures, the big ones before the small, then the big ones after it.
export function agenda(l, now = Date.now(), skip, most = 4) {
  const k = dayKey(now), us = l.filter((r) => r.c === 'US' && !r.bare && r !== skip && (r.key || r.i > 1)), today = us.filter((r) => dayKey(r.at) === k).sort((a, b) => !!b.key - !!a.key || b.i - a.i || a.at - b.at).slice(0, most).sort((a, b) => a.at - b.at);
  return [...today, ...us.filter((r) => r.key && r.at > now && dayKey(r.at) !== k).slice(0, Math.max(0, most - today.length))];
}
