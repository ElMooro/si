'use strict';
/* justhodl-portfolio: Khalid's Portfolio engine (his 2026-12-22 04:12 UTC ask). Once a day it

   1. reads weekly prices of his seven starting assets and about thirty hedges and additions (risk engine bank first, Financial Modeling
      Prep for the rest), Treasury yields, the dollar and oil from FRED, and the newest SEC filings of MSTR, BMNR and BTBT
   2. sets today's market: calm, normal or crisis, how large the swings are, and what the system's tested readings lean towards
   3. runs five million fresh market paths, reads 1, 3 and 12 month outcomes, compares eight ways of weighting, walks scenarios
   4. keeps a month by month past-data test (one new month at a time once caught up) and a daily log of what it suggested

   Writes data/portfolio-engine.json, data/portfolio-engine/{weekly,test,rows,history,_state}.json. It places no trades and holds no one's
   portfolio: a reader's own holdings are worked out in the browser by the same math file and never come here. */
const zlib = require('zlib'), M = require('./model.js'), B = require('./build.js'), co = require('./company.js'), C = M.C;
const VERSION = '1.0.4', TEST_V = 2, W = 52, BUCKET = process.env.S3_BUCKET || 'justhodl-dashboard-live', MAIN = 'data/portfolio-engine.json', DIR = 'data/portfolio-engine/';
const UA = 'JustHodl Research admin@justhodl.ai', FMP = 'https://financialmodelingprep.com/stable/', sleep = (ms) => new Promise((r) => setTimeout(r, ms));
let s3, S3, ssm, SSM;
function aws() { if (!s3) { S3 = require('@aws-sdk/client-s3'); SSM = require('@aws-sdk/client-ssm'); s3 = new S3.S3Client({ region: 'us-east-1' }); ssm = new SSM.SSMClient({ region: 'us-east-1' }); } }
async function get(key) { aws(); const o = await s3.send(new S3.GetObjectCommand({ Bucket: BUCKET, Key: key })); let b = Buffer.from(await o.Body.transformToByteArray()); if (b[0] === 0x1f && b[1] === 0x8b) b = zlib.gunzipSync(b); return JSON.parse(b.toString('utf8')); }
async function maybe(key) { try { return await get(key); } catch (e) { if (/NoSuchKey|NotFound|AccessDenied/.test(e.name || '')) return null; throw e; } }
async function put(key, doc, age) { aws(); await s3.send(new S3.PutObjectCommand({ Bucket: BUCKET, Key: key, Body: JSON.stringify(doc), ContentType: 'application/json', CacheControl: 'max-age=' + (age || 900) })); }
async function secret(names, param) { for (const n of names) if (process.env[n]) return process.env[n]; aws(); return (await ssm.send(new SSM.GetParameterCommand({ Name: param, WithDecryption: true }))).Parameter.Value; }
/* one web read, three tries; errors never carry the address, which may hold a key */
async function web(url, label, o) {
  let last = 'no answer'; for (let k = 0; k < 3; k++) { try { const r = await fetch(url, { headers: Object.assign({ 'User-Agent': UA }, (o || {}).headers), signal: AbortSignal.timeout(45000) }); if (r.ok) return (o || {}).text ? await r.text() : await r.json(); last = 'HTTP ' + r.status; if (r.status === 404) break; } catch (e) { last = e.name || 'error'; } await sleep(1200 * (k + 1)); }
  throw new Error(label + ': ' + last);
}
async function pool(items, n, f) { const out = new Array(items.length); let i = 0; await Promise.all(Array.from({ length: n }, async () => { while (i < items.length) { const k = i++; out[k] = await f(items[k], k); } })); return out; }

/* ------------------------------------------------------------------ prices */
const BANK = { SPY: 1, QQQ: 1, IWM: 1, EFA: 1, EEM: 1, VNQ: 1, XLV: 1, XLP: 1, XLU: 1, SMH: 1, TLT: 1, IEF: 1, SHY: 1, TIP: 1, LQD: 1, HYG: 1, GLD: 1, SLV: 1, USO: 1, DBC: 1, UUP: 1, BTCUSD: 1, ETHUSD: 1, NVDA: 1 };
async function prices(sym, fmp, to) {
  if (BANK[sym]) { try { const d = await get('risk-engine-bank/v1/' + encodeURIComponent(sym) + '.json.gz'); if (d.rows && d.rows.length > 200) return { rows: d.rows.map((x) => [x[0], x[1]]), from: 'bank' }; } catch (e) { /* the provider is next */ } }
  /* the sell rules' store holds the same closes, checked against a second source every week (the provider halves MicroStrategy's 62% fall of March 20 2000) */
  try { const d = await get('sell-rules-bank/v1/' + encodeURIComponent(sym) + '.json.gz'), r = d.rows || []; if (r.length > 200 && Date.parse(to) - Date.parse(r[r.length - 1][0]) < 5 * 864e5) return { rows: r.map((x) => [x[0], x[1]]), from: 'bank' }; } catch (e) { /* the provider is next */ }
  const got = new Map(); for (const [a, b] of [['1990-01-01', '2009-12-31'], ['2010-01-01', to]]) for (const x of await web(FMP + 'historical-price-eod/dividend-adjusted?symbol=' + encodeURIComponent(sym) + '&from=' + a + '&to=' + b + '&apikey=' + fmp, 'FMP ' + sym) || []) { const c = x.adjClose == null ? x.close : x.adjClose; if (c > 0) got.set(String(x.date).slice(0, 10), c); }
  return { rows: [...got.entries()].sort((p, q) => (p[0] < q[0] ? -1 : 1)), from: 'FMP' };
}
async function fred(id, key) { const d = await web('https://api.stlouisfed.org/fred/series/observations?series_id=' + id + '&api_key=' + key + '&file_type=json&observation_start=1962-01-01', 'FRED ' + id); return d.observations.filter((o) => o.value !== '.' && o.value !== '').map((o) => [o.date, Number(o.value)]); }

/* rows -> daily returns on the S&P 500's trading days; a price older than a week is a gap */
function align(cal, rows) { let j = 0, last = null, ld = null, prev = null; return cal.map((d) => { while (j < rows.length && rows[j][0] <= d) { last = rows[j][1]; ld = rows[j][0]; j++; } const cur = last != null && (Date.parse(d) - Date.parse(ld)) / 864e5 <= 7 ? last : null, r = prev != null && cur != null ? cur / prev - 1 : null; prev = cur; return r; }); }
function level(dates, rows) { let j = 0, l = null; return dates.map((d) => { while (j < rows.length && rows[j][0] <= d) { l = rows[j][1]; j++; } return l; }); }
/* everything the model needs, on one weekly calendar; a running week counts from its last close */
function weeklyData(bars, fr, erp) {
  const cal = bars.SPY.map((r) => r[0]), we = C.weekEnds(cal); if (we.ix[we.ix.length - 1] !== cal.length - 1) { we.ix.push(cal.length - 1); we.d.push(cal[cal.length - 1]); }
  const wk = {}; for (const s in bars) wk[s] = C.weekly(align(cal, bars[s]), we.ix); const pos = (x) => x.filter((r) => r[1] > 0), w = (id) => C.weekly(align(cal, pos(fr[id])), we.ix);
  const u1 = w('DTWEXBGS'), u0 = w('DTWEXM'), oil = w('DCOILWTICO'), y10 = level(we.d, fr.DGS10), bill = level(we.d, fr.DTB3), weeks = we.d.slice(1);
  const ust = wk.IEF.map((x, i) => (x != null ? x : y10[i] != null && y10[i + 1] != null ? -7.3 * (y10[i + 1] - y10[i]) / 100 + y10[i] / 100 / W : null));
  const fw = [wk.SPY, wk.QQQ, ust, wk.GLD, u1.map((x, i) => (x != null ? x : u0[i])).map((x) => (x == null ? 0 : x)), wk.USO.map((x, i) => (x != null ? x : oil[i])), wk.HYG, wk.BTCUSD, wk.ETHUSD];
  const cashW = bill.slice(1).map((x) => (x == null ? 0 : Math.log1p(x / 100) / W)), yearly = {}; ((erp.annual || {}).rows || []).forEach((r) => { const j = erp.annual.cols.findIndex((c) => c.key === 'implied_erp_fcfe'); if (r[j] != null) yearly[r[0]] = r[j]; });
  const term = (t) => ((y10[t + 1] || 0) - (bill[t + 1] || 0)) / 100;
  // the premium over bills as it could be read then: last year-end's implied premium over the 10-year yield, plus the 10-year's gap over bills
  const ix = new Map(weeks.map((x, i) => [x, i])), erpAt = (d) => C.clamp((yearly[Number(d.slice(0, 4)) - 1] || 0.045) + term(ix.get(d)), 0.02, 0.08);
  return { cal, weeks, wk, fw, cashW, erpAt, termAt: (t) => C.clamp(term(t), -0.01, 0.03), y10, bill };
}

/* ------------------------------------------------------------------ SEC filings */
const plain = (h) => h.replace(/<(script|style)[^>]*>[\s\S]*?<\/\1>/gi, ' ').replace(/<\/(tr|p|div|li)>/gi, '\n').replace(/<[^>]+>/g, ' ').replace(/&nbsp;|&#160;|&#xa0;/gi, ' ').replace(/&amp;/gi, '&').replace(/&rsquo;|&#8217;|&#x2019;/gi, '’').replace(/&#8212;|&mdash;/gi, '—').replace(/&#8211;|&ndash;/gi, '–').replace(/&#(\d+);/g, (_, n) => { try { return String.fromCodePoint(Number(n)); } catch (e) { return ' '; } }).replace(/&[a-z]+;/gi, ' ');
async function filings(sym, cache, log) {
  const cik = co.CIK[sym], a = co.ANCHOR[sym], j = await web('https://data.sec.gov/submissions/CIK' + String(cik).padStart(10, '0') + '.json', 'SEC list ' + sym), r = j.filings.recent, recs = [], facts = {};
  await sleep(150); let quarter = null; const want = [];
  for (let i = 0; i < r.form.length; i++) { if (/^10-[QK]$/.test(r.form[i]) && (!quarter || r.reportDate[i] > quarter.end)) quarter = { end: r.reportDate[i], filed: r.filingDate[i], acc: r.accessionNumber[i], form: r.form[i] }; if (r.form[i] === '8-K' && r.filingDate[i] > a.quarter && /7\.01|8\.01|2\.02/.test(r.items[i])) want.push({ filed: r.filingDate[i], acc: r.accessionNumber[i], doc: r.primaryDocument[i] }); }
  for (const f of want.slice(0, 45)) {
    if (cache[f.acc]) { recs.push(cache[f.acc]); continue; }
    try {
      const base = 'https://www.sec.gov/Archives/edgar/data/' + cik + '/' + f.acc.replace(/-/g, '') + '/', names = [f.doc]; if (sym !== 'MSTR') { const d = await web(base + 'index.json', 'SEC folder ' + sym); await sleep(150); for (const x of d.directory.item) if (/ex.?99|9901|99-?1/i.test(x.name) && /\.html?$/i.test(x.name)) names.push(x.name); }
      const p = {}; for (const n of names.slice(0, 4)) { const q = co.PARSE[sym](plain(await web(base + n, 'SEC filing ' + sym, { text: true }))); await sleep(150); for (const k in q) if (p[k] == null) p[k] = q[k]; }
      const rec = { filed: f.filed, acc: f.acc, p }; cache[f.acc] = rec; recs.push(rec);
    } catch (e) { log.push(String(e.message).slice(0, 100)); }
  }
  try { const c = await web('https://data.sec.gov/api/xbrl/companyconcept/CIK' + String(cik).padStart(10, '0') + '/dei/EntityCommonStockSharesOutstanding.json', 'SEC shares ' + sym), u = c.units.shares.sort((p, q) => (p.end < q.end ? -1 : 1)), l = u[u.length - 1]; if (l) facts.shares = [l.end, l.val]; } catch (e) { /* MSTR reports its share classes apart; the weekly filings carry it */ }
  if (quarter) facts.quarter = quarter; return { recs, facts, newest: want[0] || null };
}

/* ------------------------------------------------------------------ what the system's tested readings lean towards, from -1 to 1 per factor */
const BOARD = { SPX: 'SPY', NDX: 'QQQ', UST: 'IEF', USD: 'DX-Y.NYB', OIL: 'CLUSD', HY: 'HYG' }, DESK = { gold: 'GOLD', btc: 'BTC', eth: 'ETH', bonds: 'UST', spy: 'SPX', qqq: 'NDX', dollar: 'USD' };
// only what held up after 2010 counts: the score's buy reads (its sell reads did no worse than its holds) and the favor or avoid calls of Final decisions
function leanings(score, desk) {
  const out = {}; for (const f in BOARD) { const b = score && (score.board || []).find((x) => x.id === BOARD[f]); if (b && b.score >= 70) (out[f] = out[f] || []).push({ v: C.clamp((b.score - 50) / 50, -1, 1), from: 'Combined score', read: b.read, score: b.score }); }
  const cn = (desk && desk.conclusion) || {}; for (const x of (cn.favor || []).concat(cn.avoid || [])) { const f = DESK[x.id]; if (f && x.score != null) (out[f] = out[f] || []).push({ v: C.clamp(x.score, -1, 1), from: 'Final decisions', read: x.score > 0 ? 'favor' : 'hold less', score: x.score }); }
  return C.FACTORS.map((f) => ({ f, v: out[f] ? C.mean(out[f].map((x) => x.v)) : 0, parts: out[f] || [] }));
}

const MENUS = {
  wide: [{ s: 'BILL', cash: true }, { s: 'SPY', i: 0 }, { s: 'QQQ', i: 1 }, { s: 'IEF', i: 2 }, { s: 'GLD', i: 3 }, { s: 'BTC', i: 7 }, { s: 'ETH', i: 8 }],
  his: [{ s: 'BILL', cash: true }, { s: 'SPY', i: 0 }, { s: 'BTC', i: 7 }, { s: 'ETH', i: 8 }, { s: 'MSTR', since: '2020-08-11' }, { s: 'BMNR', since: '2025-06-30' }, { s: 'BTBT', since: '2025-06-25' }],
};
const COST = { BILL: 0, SPY: 0.0005, QQQ: 0.0005, IEF: 0.0005, GLD: 0.0005, BTC: 0.0025, ETH: 0.0025, MSTR: 0.0025, BMNR: 0.0025, BTBT: 0.005 };
function testDocument(d, rows, at) {
  const eras = { wide: [['1998', '2011'], ['2011', '2100'], ['1998', '2100']], his: [['2011', '2100'], ['2016', '2100'], ['2020-09', '2100']] }, o = { version: VERSION, generated_at: at, months: rows.length, from: rows[0].d, to: rows[rows.length - 1].d, limit: 0.2, costs: COST, books: {}, forecasts: {} };
  for (const m of ['wide', 'his']) { const w = M.walk(d, rows, m, COST); if (!w) continue; o.books[m] = { d: w.d, g: {}, turn: {}, eras: eras[m].map(([a, b]) => { const s = {}; for (const k in w.g) { const x = M.stats(d, w.d, w.g[k], a, b); if (x) { s[k] = {}; for (const z in x) s[k][z] = B.r4(x[z]); } } return { from: a, to: b, s }; }) }; for (const k in w.g) { o.books[m].g[k] = w.g[k].map((x) => +x.toPrecision(5)); o.books[m].turn[k] = B.r3(w.turn[k]); } }
  for (const [a, b] of [['1998', '2011'], ['2011', '2100'], ['1998', '2100']]) { const g = M.gradeForecasts(rows, a, b), z = {}; for (const s in g) z[s] = g[s].map((x) => { if (!x) return null; const y = {}; for (const k in x) y[k] = B.r3(x[k]); return y; }); o.forecasts[a + '-' + (b === '2100' ? 'now' : b)] = z; }
  // past weights of the suggested mix, month by month
  o.weights = {}; for (const m of ['wide', 'his']) { const names = MENUS[m].map((x) => x.s), rs = rows.filter((r) => r.w[m]); o.weights[m] = { s: names, d: rs.map((r) => r.d), w: rs.map((r) => names.map((s) => { const i = r.w[m].s.indexOf(s); return i < 0 ? null : r.w[m].w.steady[i]; })) }; }
  o.states = { d: rows.map((r) => r.d), now: rows.map((r) => r.now) }; return o;
}

async function run(event, context) {
  const t0 = Date.now(), clock = () => (Date.now() - t0) / 1000, left = () => (context && context.getRemainingTimeInMillis ? context.getRemainingTimeInMillis() / 1000 : 800 - clock()), at = new Date().toISOString(), day = at.slice(0, 10), log = [];
  const [fmp, fk] = [await secret(['FMP_KEY', 'FMP_API_KEY'], '/justhodl/fmp/api-key'), await secret(['FRED_API_KEY', 'FRED_KEY'], '/justhodl/fred/api-key')];
  const state = (await maybe(DIR + '_state.json')) || { filings: {} };
  const need = [...new Set(['SPY', 'QQQ', 'IEF', 'GLD', 'USO', 'HYG', 'BTCUSD', 'ETHUSD', 'MSTR', 'BMNR', 'BTBT', 'WYFI'].concat(B.EXTRAS.map((e) => e.s)))], bars = {}, from = {};
  await pool(need, 6, async (s) => { try { const x = await prices(s, fmp, day); if (x.rows.length) { bars[s] = x.rows; from[s] = x.from; } else log.push(s + ': no prices'); } catch (e) { log.push(String(e.message).slice(0, 80)); } });
  for (const s of ['SPY', 'QQQ', 'IEF', 'GLD', 'USO', 'HYG', 'BTCUSD', 'ETHUSD']) if (!bars[s]) throw new Error('no prices for ' + s + ', nothing published');
  const fr = {}; for (const id of ['DTB3', 'DGS10', 'DTWEXBGS', 'DTWEXM', 'DCOILWTICO']) fr[id] = await fred(id, fk);
  const [erp, score, desk, regime, coins] = await Promise.all(['data/equity-risk-premium.json', 'data/combined-score.json', 'data/decision-desk.json', 'data/regime-verdict.json', 'data/crypto-treasuries/history.json'].map(maybe));
  const d = weeklyData(bars, fr, erp || {}); d.px = {}; for (const s in bars) d.px[s] = bars[s][bars[s].length - 1][1]; d.menus = MENUS; d.extra = { MSTR: d.wk.MSTR, BMNR: d.wk.BMNR, BTBT: d.wk.BTBT };
  // companies
  const cg = {}; const cr = coins && coins.rows && coins.rows[coins.rows.length - 1]; if (cr) for (const s in cr.h || {}) cg[s] = Object.assign({ on: cr.d }, cr.h[s]);
  const sheets = {}, seen = {}; for (const s of ['MSTR', 'BMNR', 'BTBT']) { try { const f = await filings(s, state.filings, log); seen[s] = f; sheets[s] = co.sheet(s, f.recs, f.facts, cg); } catch (e) { log.push(String(e.message).slice(0, 100)); sheets[s] = co.sheet(s, Object.values(state.filings).filter((r) => r.sym === s), null, cg); } }
  for (const s in seen) for (const r of seen[s].recs) r.sym = s;
  const fetched = clock();
  // today's market
  const t = d.weeks.length - 1, us = (erp || {}).us || {}, bill = d.bill[t + 1], cash = Math.log1p(bill / 100), lean = leanings(score, desk);
  const base = { cash, erp: C.clamp((us.premium || 0.045) + d.termAt(t), 0.02, 0.08), term: d.termAt(t) }, x = M.calibrateAt(d.fw, d.cashW, d.weeks, base), cal = x.cal;
  cal.tilt = lean.map((l, i) => 0.15 * l.v * cal.vol[i]);                      // a full lean is worth 0.15 of yearly reward per unit of risk, fading by half in six months
  const coin = { BTC: d.px.BTCUSD, ETH: d.px.ETHUSD }, a = B.assets(d, cal, x.pm, sheets, coin), ctx = { cal, list: a.list, info: a.info };
  const T = B.today(d, ctx, { seed: C.hash(day), paths: event.paths || 5000000, clock, stopAt: clock() + Math.min(420, left() * 0.55) });
  const mark = clock(), scen = B.scenarios(d), sr = B.scenarioReads(ctx, T, scen), wrong = B.wrongInputs(ctx, T, 'balanced');
  // suggested changes to seven equal parts, the starting point before he sets his own
  const seven = T.mine.map((i) => a.list[i]), hedge = a.list.map((p, i) => i).filter((i) => a.info[a.list[i].s].role === 'hedge' || ['QQQ', 'USMV'].includes(a.list[i].s)), sg = C.suggest(T.A, T.meta, T.eq, { cashG: Math.exp(cash), add: hedge });
  const names = seven.map((p) => p.s), lk = B.links(d, names), R = lk.corr.map((r) => r.map((v) => (v == null ? 0 : v))), riskOf = (w) => { const s = C.tailShares(T.A, w, 12, 0.05).share; return a.list.map((p, i) => [p.s, B.r3(s[i])]).filter((z) => z[1]); };
  const doc = {
    engine: 'justhodl-portfolio', version: VERSION, generated_at: at, as_of: d.weeks[t], paths: T.paths, pilot: T.pilot,
    market: { state: cal.now.map(B.r3), stateName: ['calm', 'normal', 'crisis'][cal.now.indexOf(Math.max(...cal.now))], longRun: cal.stat.map(B.r3), spxVol: B.r3(x.nowVol[0]), spxVolUsual: B.r3(cal.vol[0]), btcVol: B.r3(x.nowVol[7]), ethVol: B.r3(x.nowVol[8]), bill, y10: d.y10[t + 1], implied: us.premium_pct || null, impliedOn: us.as_of || null, regime: regime ? (regime.headline || {}).text : null, lean: lean.map((l) => ({ f: l.f, v: B.r3(l.v), parts: l.parts })) },
    premiums: x.pm.parts.map((p, i) => ({ f: p.f, start: B.r4(p.start), record: B.r4(p.record), years: +p.years.toFixed(1), weight: B.r3(p.weight), m: B.r4(p.m), s: B.r4(p.s), tilt: B.r4(cal.tilt[i]) })),
    cal: B.slim(Object.assign({}, cal, { L: undefined })), assets: a.list.map((p, i) => Object.assign({ s: p.s }, a.info[p.s], { i: undefined, fi: a.info[p.s].i, px: p.s === 'BTC' ? coin.BTC : p.s === 'ETH' ? coin.ETH : d.px[p.s] || null, p: B.slim(p), r: T.reads[i], first: firstWeek(d, p.s) })),
    companies: sheets, goals: {}, methods: B.METHODS, mixes: T.mixReads, scenarios: scen.map((s, i) => Object.assign({}, s, { r: sr[i] })), replays: B.replays(d, a.info), wrong, links: lk, bets: { list: B.r3(C.betsOfList(R)), even: B.r3(C.bets(T.cov7.C, seven.map(() => 1 / seven.length))) },
    suggest: { base: sg.base, tail: sg.tail.share.map(B.r3), tries: sg.tries.map((z) => ({ type: z.type, s: a.list[z.i].s, to: z.to == null ? null : a.list[z.to].s, size: B.r3(z.size), avg: B.r4(z.after.avg), mid: B.r4(z.after.mid), es: B.r4(z.after.es), ratio: B.r3(z.after.ratio), rr: B.r3(z.after.rr) })).sort((p, q) => (q.rr || -9) - (p.rr || -9)).slice(0, 40) },
    hedges: B.hedgeTests(d), run: { fetched: +fetched.toFixed(1), pilot: +T.seconds[0].toFixed(1), long: +T.seconds[1].toFixed(1), rest: 0 }, notes: log, sources: ['Financial Modeling Prep (dividend-adjusted closes)', 'FRED (Treasury bills and yields, dollar, oil)', 'SEC EDGAR (MSTR, BMNR and BTBT filings)', 'Aswath Damodaran, NYU Stern (implied stock premium)'],
  };
  for (const g of B.GOALS) { const o = T.goals[g.id], line = (w) => { const r = {}; a.list.forEach((p, i) => { if (w[i] > 0.0004) r[p.s] = B.r3(w[i]); }); return r; }; doc.goals[g.id] = { n: g.n, limit: g.limit, w: {}, wider: line(o.wider), risk: riskOf(o.w.steady), widerRisk: riskOf(o.wider), bets: B.r3(C.bets(T.cov7.C, T.mine.map((i) => o.w.steady[i]))) }; for (const k in o.w) doc.goals[g.id].w[k] = line(o.w[k]); }
  doc.evenRisk = riskOf(T.eq); doc.run.rest = +(clock() - mark).toFixed(1);
  // the past-data test: whole months only, a few new ones per run until caught up
  const me = M.monthEnds(d.weeks, '1998-01-01'), kept = await maybe(DIR + 'rows.json'), have = new Map(((kept && kept.v === TEST_V && kept.rows) || []).map((r) => [r.d, r])); let made = 0; const rows = [];
  const stop = clock() + Math.max(0, left() - 60); for (const k of me) { const key = d.weeks[k]; if (!have.has(key)) { if (clock() > stop || event.no_test) continue; have.set(key, M.monthStep(d, k, {})); made++; } }
  for (const k of me) if (have.has(d.weeks[k])) rows.push(have.get(d.weeks[k])); const filled = M.fill(d, rows); doc.test = { months: rows.length, of: me.length, made, filled };
  if (rows.length === me.length) { const tst = testDocument(d, rows, at); doc.record = { wide: tst.books.wide && tst.books.wide.eras, his: tst.books.his && tst.books.his.eras, forecasts: tst.forecasts, turn: tst.books.wide && tst.books.wide.turn }; await put(DIR + 'test.json', tst); }
  if (made || filled) await put(DIR + 'rows.json', { v: TEST_V, engine: VERSION, generated_at: at, rows });
  // weekly returns for the page: replays, links and pricing of anything else the reader adds
  const I = (y) => y.map((v) => (v == null ? null : Math.round(v * 1e5))); const wkd = { generated_at: at, unit: 'log return x 100,000', weeks: d.weeks, factors: C.FACTORS, fw: d.fw.map(I), cash: I(d.cashW), s: {} }; for (const p of a.list) if (p.kind !== 'cash' && a.info[p.s].i == null) { const y = B.series(d, p.s), k = y.findIndex((v) => v != null); if (k >= 0) wkd.s[p.s] = { i: k, r: I(y.slice(k)) }; }
  const hist = (await maybe(DIR + 'history.json')) || { started: day, rows: [] }; hist.rows = hist.rows.filter((r) => r.d !== day); hist.rows.push({ d: day, as_of: doc.as_of, state: doc.market.state, w: Object.fromEntries(B.GOALS.map((g) => [g.id, doc.goals[g.id].w.steady])), wider: Object.fromEntries(B.GOALS.map((g) => [g.id, doc.goals[g.id].wider])), f: Object.fromEntries(a.list.slice(0, 7).map((p, i) => [p.s, T.reads[i].map((r) => [r.bad, r.mid, r.good, r.loss])])), px: Object.fromEntries(doc.assets.slice(0, 7).map((z) => [z.s, z.px])) }); hist.rows = hist.rows.slice(-1100);
  // keep the filing cache to what is still used
  const keep = {}; for (const s in seen) for (const r of seen[s].recs) keep[r.acc] = r; for (const k in state.filings) if (!keep[k] && !seen[state.filings[k].sym]) keep[k] = state.filings[k]; state.filings = keep; state.last = at; state.version = VERSION; state.log = log; state.from = from;
  doc.elapsed_seconds = +clock().toFixed(1);
  await put(DIR + 'weekly.json', wkd); await put(DIR + 'history.json', hist); await put(MAIN, doc); await put(DIR + '_state.json', state);
  return { ok: true, as_of: doc.as_of, paths: doc.paths, test: doc.test, notes: log, seconds: doc.elapsed_seconds, run: doc.run, balanced: doc.goals.balanced.w.steady, wider: doc.goals.balanced.wider };
}
function firstWeek(d, s) { const y = B.series(d, s), k = y.findIndex((v) => v != null); return k < 0 ? null : d.weeks[k]; }
exports.handler = async (event, context) => run(event || {}, context);
exports.parts = { align, level, weeklyData, plain, leanings, testDocument, MENUS, COST, VERSION, TEST_V };
