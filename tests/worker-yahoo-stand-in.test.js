// When Massive refuses and FMP answers nothing (its 30 day allowance was used up on 2027-01-01), last prices and headlines come from Yahoo.
'use strict';
const test = require('node:test'), assert = require('node:assert/strict'), crypto = require('node:crypto'), fs = require('node:fs'), path = require('node:path');
const { pathToFileURL } = require('node:url');
const ROOT = path.join(__dirname, '..'), load = () => import(pathToFileURL(path.join(ROOT, 'cloudflare/workers/justhodl-data-proxy/src/massive-standin.js')));
const spark = { MSFT: { timestamp: [1798750800], close: [484.5], previousClose: null, chartPreviousClose: 480 }, 'BRK-B': { timestamp: [1798750800, 1798750900], close: [500, null], previousClose: 505 }, ZZZ: { close: [null] }, OTHER: { close: [1] } };
const feed = '<?xml version="1.0"?><rss><channel><title>Feed</title><item><description>One &amp; two</description><guid isPermaLink="false">a</guid><link>https://www.example.com/a?x=1&amp;y=2</link><pubDate>Thu, 31 Dec 2026 20:15:00 +0000</pubDate><title>Stocks &quot;slip&quot;</title></item><item><link>javascript:alert(1)</link><title>bad</title></item><item><link>https://finance.yahoo.com/b</link><title><![CDATA[Bonds & gold]]></title><pubDate>x</pubDate></item></channel></rss>';
const run = async (answer, f) => { const was = globalThis.fetch, asked = []; globalThis.fetch = async (u) => { asked.push(String(u)); return answer(String(u)); }; try { return [await f(), asked]; } finally { globalThis.fetch = was; } };
const json = (d, status = 200) => new Response(JSON.stringify(d), { status });

test('prices come from Yahoo only when both others give nothing', async () => {
  const M = await load(), want = ['MSFT', 'BRK.B', 'ZZZ'];
  const [a, asked] = await run((u) => (/yahoo/.test(u) ? json(spark) : /polygon/.test(u) ? json({}, 403) : json({ 'Error Message': 'Bandwidth Limit' }, 429)), () => M.snapshotTickers('https://api.polygon.io/x', want, { FMP_KEY: 'k' }));
  assert.deepEqual(a.tickers.map((t) => [t.ticker, t.lastTrade.p, t.prevDay.c, t.todaysChangePerc]), [['MSFT', 484.5, 480, 0.9375], ['BRK.B', 500, 505, -0.9901]]); assert.equal(a.stand_in.source, 'yahoo'); assert.equal(asked.length, 3);
  const [b, one] = await run(() => json({ tickers: [{ ticker: 'MSFT' }] }), () => M.snapshotTickers('https://api.polygon.io/x', want, { FMP_KEY: 'k' })); assert.equal(b.tickers.length, 1); assert.equal(one.length, 1);
  const [c, two] = await run((u) => (/polygon/.test(u) ? json({}, 403) : json([{ symbol: 'MSFT', price: 5, previousClose: 4, timestamp: 1 }])), () => M.snapshotTickers('https://api.polygon.io/x', want, { FMP_KEY: 'k' })); assert.equal(c.tickers.length, 1); assert.equal(two.length, 2);
  const [d] = await run(() => json({}, 429), () => M.snapshotTickers('https://api.polygon.io/x', want, { FMP_KEY: 'k' })).catch((e) => [e]); assert.ok(d, 'no answer anywhere is no crash');
});
test('twenty names a request', async () => {
  const M = await load(), [, asked] = await run(() => json({}), () => M.yahooSnapshot(Array.from({ length: 45 }, (x, i) => 'T' + i))); assert.equal(asked.length, 3);
});
test('headlines: title, outlet, New York time and link, nothing but https links', async () => {
  const M = await load(), rows = M.feedRows(feed);
  assert.deepEqual(rows[0], { title: 'Stocks "slip"', site: 'example.com', date: '2026-12-31 15:15:00', url: 'https://www.example.com/a?x=1&y=2', text: 'One & two', image: '' });
  assert.equal(rows.length, 2); assert.equal(rows[1].title, 'Bonds & gold'); assert.equal(rows[1].site, 'Yahoo Finance'); assert.deepEqual(M.feedRows(''), []);
});
test('the Worker change is ledgered in both preservation chains', () => {
  const hash = (s) => crypto.createHash('sha256').update(s).digest('hex'), H = require('./helpers/worker-userstore-preservation.cjs'), t = require('./fixtures/worker-yahoo-stand-in/transition.json'), raw = fs.readFileSync(path.join(ROOT, t.path), 'utf8');
  assert.equal(hash(H.peelNewsFlow(raw, t.path)), t.after_sha256); assert.equal(hash(H.peelYahooStandIn(raw, t.path)), t.before_sha256);
  assert.match(fs.readFileSync(path.join(__dirname, 'deployment/worker_userstore_preservation.py'), 'utf8'), /raw = peel_yahoo_stand_in\(raw, file\)/);
});
