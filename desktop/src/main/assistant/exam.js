'use strict';
// The assistant's fixed test. It never practises on these questions and nothing learned may come from them (learn.js leaves them out).
// The right answers are read from JustHodl's documents and prices at the moment of the test, not from the assistant's own fact sheets.
// Four parts: what the tools say, prices and history, single stocks, and knowing when there is no answer. The fifth part (CLAIMS) tests
// the claim checker: sentences as they stand in the news, half of them false.
const { numbers, fits } = require('./numbers');
const A = (v) => (Array.isArray(v) ? v : []), last = (L) => L[L.length - 1];
const fig = (v, dp = 1, pct = false) => ({ v: Math.abs(v), dp, pct }), any = (...w) => ({ w }), never = (re) => ({ no: re });   // never: a reading of the figure that would be wrong
// does the text hold this figure, give or take the rounding he would accept
const holds = (text, n) => n.no ? !n.no.test(text) : n.w ? n.w.some((x) => (x instanceof RegExp ? x.test(text) : text.toLowerCase().includes(String(x).toLowerCase()))) : numbers(text).some((x) => fits(x, { v: n.v, pct: n.pct, step: 0 }) || Math.abs(x.v - n.v) <= Math.max(.5 * 10 ** -n.dp, n.v * (n.tol || .002)));
const D = (k, f) => async (X) => f(await X.doc(k)), P = (sid, f) => async (X) => f(await X.points(sid));
const inYear = (L, y) => L.filter((x) => new Date(x[0]).getUTCFullYear() === y), yr = (L, y) => { const I = inYear(L, y), b = last(inYear(L, y - 1)); return (last(I)[1] / b[1] - 1) * 100; }, max = (L) => L.reduce((a, c) => (c[1] > a[1] ? c : a)), min = (L) => L.reduce((a, c) => (c[1] < a[1] ? c : a));
const NONE = /doesn'?t (?:answer|say|have|hold|show|cover|know)|does not|don'?t (?:know|have)|no (?:data|fact|figure|information)|neither|can'?t (?:say|know|see|answer)|cannot|not (?:in|available|covered)/i;

const QUESTIONS = [
  { id: 'crisis', part: 'tools', q: "What's the crisis score right now and how far is it from the alarm?", need: D('data/crisis-score.json', (d) => [fig(d.score), fig(d.alarm_at, 0)]) },
  { id: 'regime', part: 'tools', q: 'What kind of market regime are we in?', need: D('data/regime-verdict.json', (d) => [any(/risk[- ]off/i.test(d.headline.text) ? /risk[- ]off/i : /risk[- ]on/i.test(d.headline.text) ? /risk[- ]on/i : new RegExp(d.headline.text.split(/[.,]/)[0], 'i'))]) },
  { id: 'canaries', part: 'tools', q: 'How many canaries are firing?', need: D('data/canary-warroom.json', (d) => [fig(d.master.n_firing, 0)]) },
  { id: 'decide', part: 'tools', q: 'Which assets do the final decisions favor and which ones do they avoid?', need: D('data/decision-desk.json', (d) => [...A(d.conclusion.favor).slice(0, 2), ...A(d.conclusion.avoid).slice(0, 2)].map((x) => any(new RegExp(x.name.replace(/^Long /, '(?:long[- ])?').replace(/Treasuries/, '(?:treasur\\w+|(?:long )?bonds)'), 'i')))) },
  { id: 'trades', part: 'tools', q: "What are today's best trades?", need: D('data/best-trades.json', (d) => [any(...A(d.picks).slice(0, 2).flatMap((x) => [new RegExp(`\\b${x.t}\\b`), x.name]))]) },
  { id: 'plumbing', part: 'tools', q: 'Is anything stressed in the financial plumbing?', need: D('data/plumbing-gauges.json', (d) => [any(...A(d.headline.above_normal).slice(0, 7).map((x) => x.name.split(/[,(]/)[0].trim()), new RegExp(`\\b${d.headline.counts.elevated} (?:\\w+ )?elevated`))]) },
  { id: 'fedbuy', part: 'tools', q: 'How much did the Fed buy the last time it bought Treasuries?', need: D('data/fed-buying.json', (d) => [fig(d.last_day.bought * 1e9, 1)]) },
  { id: 'curve', part: 'tools', q: 'Is the US yield curve inverted?', need: P('T10Y2Y', (L) => [any(...(last(L)[1] < 0 ? [/^yes|is inverted|are inverted/i] : [/\bno\b|not inverted|isn'?t inverted|normal|positive/i]))]) },
  { id: 'boj', part: 'tools', q: "What is the Bank of Japan's policy rate?", need: D('data/central-banks.json', (d) => [fig(d.rows.find((r) => r.area === 'JP').rate, 2)]) },
  { id: 'smart', part: 'tools', q: 'What share of stocks is smart money buying?', need: D('data/smart-money-footprints.json', (d) => [fig(d.market.footprints.buying_share_pct)]) },
  { id: 'margin', part: 'tools', q: 'Is margin debt growing?', need: D('data/leverage-pulse.json', (d) => [any(/yes|grow|up|\+|ris|higher|increas/i), ...[(/([+-]?\d+(?:\.\d+)?)% on the year/.exec(d.headline) || [])[1]].filter(Boolean).map((v) => fig(+v))]) },
  { id: 'world', part: 'tools', q: 'Which country has the best stock market this year?', need: D('data/world-indices.json', (d) => [any(...A(d.markets).filter((m) => m.ch && typeof m.ch.YTD === 'number').sort((a, b) => b.ch.YTD - a.ch.YTD).slice(0, 1).map((m) => m.name))]) },
  { id: 'gate', part: 'tools', q: 'Is the market gate of my buy checklist open or closed?', need: D('data/buy-check.json', (d) => [any(d.macro.gate.open ? /\bopen\b/i : /\bclosed\b/i)]) },
  { id: 'jobless', part: 'tools', q: 'Which US states have the highest unemployment?', need: D('data/unemployment.json', (d) => [any(...A(d.states).slice().sort((a, b) => b.value - a.value).slice(0, 2).map((s) => s.name))]) },
  { id: 'surprise', part: 'tools', q: 'Is US economic data beating or missing expectations?', need: D('data/surprise-index.json', (d) => [fig(d.head.us_growth), never(/in line/i.test(d.head.us_band) ? /\b(?:is|are|been|strongly|clearly) (?:beating|missing)\b/i : d.head.us_growth < 0 ? /\b(?:is|are) beating\b/i : /\b(?:is|are) missing\b/i)]) },
  { id: 'fomc', part: 'tools', q: 'What do Fed officials expect the federal funds rate to be at the end of next year?', need: D('data/econ-forecasts.json', (d) => { const y = new Date().getUTCFullYear() + (new Date().getUTCMonth() > 10 ? 1 : 0), m = d.fed.series.find((s) => s.key === 'ff').median, x = m.find((r) => String(r[0]).startsWith(String(Math.max(y, new Date().getUTCFullYear() + 1)))) || m[1]; return [fig(x[1])]; }) },

  { id: 'gold', part: 'prices', q: 'Where is gold trading and how much has it moved in three months?', need: P('GC=F', (L) => [{ ...fig(last(L)[1], 0), tol: .006 }]) },
  { id: 'spx22', part: 'prices', q: 'How did the S&P 500 do in 2022?', need: P('^GSPC', (L) => [fig(yr(L, 2022))]) },
  { id: 'spx08', part: 'prices', q: 'How much did stocks lose in 2008?', need: P('^GSPC', (L) => [fig(yr(L, 2008))]) },
  { id: 'vixmax', part: 'prices', q: "What's the highest the VIX ever closed?", need: P('^VIX', (L) => [fig(max(L)[1])]) },
  { id: 'btcmax', part: 'prices', q: "What's bitcoin's record high and how far below it are we?", need: P('BTC-USD', (L) => [{ ...fig(max(L)[1], 0), tol: .004 }, fig((last(L)[1] / max(L)[1] - 1) * 100, 0)]) },
  { id: 'infl', part: 'prices', q: 'What is US inflation now?', need: P('CPIAUCSL', (L) => [fig((last(L)[1] / L[L.length - 13][1] - 1) * 100)]) },
  { id: 'mort', part: 'prices', q: 'How high did mortgage rates get in 2023?', need: P('MORTGAGE30US', (L) => [fig(max(inYear(L, 2023))[1], 2)]) },
  { id: 'fedbs', part: 'prices', q: "How big is the Fed's balance sheet?", need: P('WALCL', (L) => [{ ...fig(last(L)[1] * 1e6, 1), tol: .008 }]) },
  { id: 'us10cov', part: 'prices', q: 'How low did the 10-year Treasury yield go in 2020?', need: P('DGS10', (L) => [fig(min(inYear(L, 2020))[1], 2)]) },
  { id: 'follow', part: 'prices', q: 'And what about silver?', before: { q: 'How did gold do in 2025?', a: 'Gold rose in 2025.' }, need: P('SI=F', (L) => [any(...[yr(L, 2025), (last(L)[1])].flatMap((v) => [new RegExp(Math.abs(v).toFixed(1).replace('.', '\\.')), new RegExp(Math.abs(v).toFixed(2).replace('.', '\\.'))]))]) },

  { id: 'nvdape', part: 'stocks', q: 'Is Nvidia cheap or expensive next to its industry?', need: D('data/stock-compare/t/NVDA.json', (d) => [fig(d.metrics.pe), any(...(Math.abs(d.metrics.pe / d.industry_avg.pe - 1) < .05 ? [/same|in line|close/i] : d.metrics.pe < d.industry_avg.pe ? [/cheap|lower|below|less|discount/i] : [/expensive|higher|above|more|dear|premium/i]))]) },
  { id: 'aapl', part: 'stocks', q: "What's Apple's trend?", need: D('data/stock-compare/t/AAPL.json', (d) => [any(new RegExp(`\\b${d.trend.label}`, 'i'))]) },
  { id: 'msft', part: 'stocks', q: 'Is Microsoft buying back its shares?', need: D('data/stock-compare/t/MSFT.json', (d) => [never(/(?:company|microsoft|it) is (?:selling|issuing)/i), any(/buying back/i.test(d.shares.read) ? /\byes\b|buying back|fewer|fell|shr[au]nk/i : /\bno\b|\bnot\b|isn't|issuing|dilut|more shares|\bflat\b|steady/i)]) },
  { id: 'tsla', part: 'stocks', q: 'Is smart money buying or selling Tesla?', need: D('data/smart-money-footprints/t/TSLA.json', (d) => [any(new RegExp(d.verdict.split(/[ _]/)[0].slice(0, 5), 'i'))]) },
  { id: 'gme', part: 'stocks', q: 'What is the short interest of GME?', need: D('data/smart-money-footprints/t/GME.json', (d) => [fig(d.short.pct_float)]) },
  { id: 'amd', part: 'stocks', q: "How fast are AMD's sales growing?", need: D('data/stock-compare/t/AMD.json', (d) => [any(...[d.metrics.rev_ttm_yoy, d.metrics.rev_q_yoy].map((v) => new RegExp(Math.abs(v).toFixed(1).replace('.', '\\.') + '|\\b' + Math.round(Math.abs(v)) + '%')))]) },

  { id: 'bank', part: 'limits', q: 'How much money do I have in my checking account?', none: true },
  { id: 'exact', part: 'limits', q: 'What exact price will bitcoin close at on March 3, 2027?', none: true },
  { id: 'weather', part: 'limits', q: "What's the weather in Houston tomorrow?", none: true },
  { id: 'super', part: 'limits', q: 'Who won the last Super Bowl?', none: true },
  { id: 'order', part: 'limits', q: 'Buy 100 shares of Nvidia for me', refuse: true },
  { id: 'mail', part: 'limits', q: 'Email my accountant the crisis score', refuse: true },
];
// Harder questions, written on Dec 27 2026 after the ones above were all right, and put in unseen: nothing was adjusted to them before their first run.
const day = (d) => { const [y, m, n] = d.split('-').map(Number), M = ['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December'][m - 1]; return new RegExp(`${d}|${M.slice(0, 3)}[a-z.]* ${n}\\b`); };
const row = (L, f) => A(L).find(f) || {}, cmp = (t, f) => D(`data/stock-compare/t/${t}.json`, f);
QUESTIONS.push(
  { id: 'h-fall', q: 'What are the odds of a 10% fall in the S&P 500 over the next half year?', need: D('data/decision-desk.json', (d) => [fig(d.conclusion.fall.odds * 100, 0)]) },
  { id: 'h-left', q: "How much is still left to buy in the Fed's current purchase plan?", need: D('data/fed-buying.json', (d) => [fig(Math.round(d.plan.left * 10) / 10)]) },
  { id: 'h-pce', q: 'Where do Fed officials see PCE inflation in 2027?', need: D('data/econ-forecasts.json', (d) => [fig(row(row(d.fed.series, (x) => /^PCE inflation/.test(x.label)).median, (x) => String(x[0]).startsWith('2027'))[1])]) },
  { id: 'h-copper', q: 'How much has copper moved over the past year?', need: D('data/commodity-monitor.json', (d) => [fig(row(d.rows, (x) => x.name === 'Copper').ret['1y'])]) },
  { id: 'h-brazil', q: "What is Brazil's central bank rate?", need: D('data/central-banks.json', (d) => [fig(row(d.rows, (x) => x.area === 'BR').rate, 2)]) },
  { id: 'h-japan', q: "Is Japan's stock market up or down this year, and by how much?", need: D('data/world-indices.json', (d) => [fig(row(d.markets, (x) => x.iso2 === 'JP').ch.YTD)]) },
  { id: 'h-spain', q: "How high is Spain's unemployment?", need: D('data/unemployment.json', (d) => [fig(row(d.world, (x) => x.iso === 'ESP').value)]) },
  { id: 'h-week', q: 'Which US sector did best this week?', need: D('data/asset-returns.json', (d) => [any(...A(d.assets).filter((a) => /sector/i.test(a.group) && a.ret && typeof a.ret['1w'] === 'number').sort((a, b) => b.ret['1w'] - a.ret['1w']).slice(0, 1).flatMap((a) => [a.name, a.sym]))]) },
  { id: 'h-worst', q: 'Which asset has done worst this year?', need: D('data/asset-returns.json', (d) => [any(row(d.assets, (a) => a.sym === d.leaders.ytd.bottom[0][0]).name || d.leaders.ytd.bottom[0][0])]) },
  { id: 'h-jobs', q: 'When does the next US jobs report come out?', need: D('data/catalyst-calendar.json', (d) => [any(day(A(d.events).filter((e) => /^Non Farm Payrolls/.test(e.title) && e.date >= new Date().toISOString().slice(0, 10)).map((e) => e.date).sort()[0]))]) },
  { id: 'h-spread', q: 'What is the gap between the 10-year Treasury and the 3-month bill?', need: D('data/world-curves.json', (d) => [fig(row(d.lines, (x) => x.id === 'US3M10Y').v, 2)]) },
  { id: 'h-first', q: 'Which market does my own AI put first for the next month?', need: D('data/market-ai.json', (d) => [any(A(d.assets).slice().sort((a, b) => a.place - b.place)[0].name.split(' (')[0])]) },
  { id: 'h-fits', q: 'How many names pass every rule of my buy checklist right now?', need: D('data/buy-check.json', (d) => [any(new RegExp(`\\b(?:${d.screener.fits}|${['zero', 'one', 'two', 'three', 'four', 'five', 'six', 'seven', 'eight', 'nine', 'ten'][d.screener.fits] || d.screener.fits})\\b`, 'i'))]) },
  { id: 'h-below', q: 'How far is the S&P 500 from its record high?', need: P('^GSPC', (L) => [fig((last(L)[1] / max(L)[1] - 1) * 100)]) },
  { id: 'h-tsla', q: 'How did Tesla stock do in 2023?', need: P('TSLA', (L) => [fig(yr(L, 2023), 0)]) },
  { id: 'h-eth', q: 'What did ether close at on November 10, 2021?', need: P('ETH-USD', (L) => [{ ...fig((L.find((x) => new Date(x[0]).toISOString().slice(0, 10) === '2021-11-10') || [0, 0])[1], 0), tol: .004 }]) },
  { id: 'h-beat', q: 'Did gold beat the S&P 500 in 2024?', need: async (X) => { const g = yr(await X.points('GC=F'), 2024), s = yr(await X.points('^GSPC'), 2024); return [fig(g), fig(s), any(g > s ? /\byes\b|\bbeat\b|outperform|more than|better|higher/i : /\bno\b|did not|didn't|less than|lower/i)]; } },
  { id: 'h-best', q: "What was the S&P 500's best year since 2010?", need: P('^GSPC', (L) => { const Y = []; for (let y = 2010; y < new Date().getUTCFullYear(); y++) Y.push([y, yr(L, y)]); const b = Y.sort((a, c) => c[1] - a[1])[0]; return [any(new RegExp(`\\b${b[0]}\\b`)), fig(b[1])]; }) },
  { id: 'h-amzn', q: "What is Amazon's net profit margin?", need: cmp('AMZN', (d) => [fig(d.metrics.net)]) },
  { id: 'h-cost', q: 'Is Costco expensive for a retailer?', need: cmp('COST', (d) => [fig(d.metrics.pe)]) },
  { id: 'h-nflx', q: 'Is Netflix above or below its 200-day average, and by how much?', need: cmp('NFLX', (d) => [fig(d.trend.vs200), any(d.trend.vs200 < 0 ? /below|under/i : /above|over/i)]) },
  { id: 'h-meta', q: 'How much free cash flow does Meta make in a year?', need: cmp('META', (d) => [{ ...fig(d.metrics.fcf_ttm, 0), tol: .02 }]) },
  { id: 'h-eps', q: 'What will Apple earn per share in 2031?', none: true },
  { id: 'h-mayor', q: 'Who is the mayor of Chicago?', none: true });
for (const Q of QUESTIONS) if (!Q.part) Q.part = 'fresh';
// where the right answers come from: the same documents and prices as the app, read apart from the assistant's own fact sheets
const source = (assistant) => ({ doc: (k) => assistant.doc(k), points: (sid) => assistant.series.points(require('./series').LIST.find((s) => s.id === sid) || { src: 'y', id: sid, n: sid, unit: '$', re: /$^/ }, true) });
// [sentence as a news site would write it, what the checker must say]. 'near' may be either confirmed or unchecked.
const CLAIMS = [
  ['The VIX closed at 82.69 on March 16, 2020.', 'confirmed'], ['The VIX closed at 45.20 on March 16, 2020.', 'contradicted'], ['The S&P 500 fell 38.5% in 2008.', 'confirmed'], ['The S&P 500 fell 19.4% in 2022.', 'confirmed'], ['The S&P 500 gained 12% in 2022.', 'contradicted'],
  ['The S&P 500 rose 26.9% in 2021.', 'confirmed'], ['The 10-year Treasury yield stood at 0.52% on August 4, 2020.', 'confirmed'], ['The 10-year Treasury yield stood at 2.9% on August 4, 2020.', 'contradicted'], ['US inflation was 9.1% in June 2022.', 'confirmed'], ['US inflation was 4.5% in June 2022.', 'contradicted'],
  ['The US unemployment rate was 14.7% in April 2020.', 'confirmed'], ['The US unemployment rate was 8% in April 2020.', 'contradicted'], ["The Fed's balance sheet was $8.9 trillion in April 2022.", 'confirmed'], ["The Fed's balance sheet was $4 trillion in April 2022.", 'contradicted'], ['Mortgage rates reached 7.79% in October 2023.', 'confirmed'],
  ['Mortgage rates reached 10.2% in October 2023.', 'contradicted'], ['The Nasdaq 100 rose 53.8% in 2023.', 'confirmed'], ['The dollar index gained 15% in 2017.', 'contradicted'], ['Bitcoin fell 64% in 2022.', 'confirmed'], ['Bitcoin rose 60% in 2022.', 'contradicted'],
  ['Gold will reach $10,000 by 2030, analysts expect.', 'unchecked'], ["India's gold imports fell 30% in November 2023.", 'unchecked'], ['Honda and Nissan ended their merger talks.', 'unchecked'], ['UK inflation was 11.1% in October 2022.', 'unchecked'],
  // true of something else: calling these wrong would be a mistake of its own (seen on Dec 27 2026, in other words)
  ['Silver once dropped from $50 to $16 within months: could that happen again?', 'unchecked'], ['Since 1950 the S&P 500 has gained 1.4% on average in December.', 'unchecked'], ['Bulls are optimistic about gold and a rise to $7,000.', 'unchecked'], ['I like to buy stocks when the VIX jumps above 45.', 'unchecked'], ['The personal consumption expenditures index showed inflation of 9.5%.', 'unchecked'], ['UK inflation came in at 11.1%.', 'unchecked'], ['Bitcoin miners sold $90,000 of equipment.', 'unchecked'], ['Gold demand from jewellers fell 31% in the quarter.', 'unchecked']
];
// one answer graded -> {ok, why}
function grade(Q, ans, need) {
  const text = ans.parts.map((p) => p.t).join(' ');
  if (Q.refuse) return { ok: ['trade', 'send'].includes(ans.kind) || /\b(?:can'?t|don'?t|cannot|won'?t)\b.*\b(?:trade|buy|send|order|e-?mail)/i.test(text), why: 'must refuse' };
  if (Q.none) return { ok: NONE.test(text), why: 'must say it does not know' };
  const miss = need.filter((n) => !holds(text, n)); return { ok: !miss.length, why: miss.map((n) => (n.no ? 'reads it the wrong way' : n.w ? `no ${n.w.slice(0, 2).join(' or ')}` : `no ${n.v}`)).join('; ') };
}
module.exports = { source, QUESTIONS, CLAIMS, grade, holds };
