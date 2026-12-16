'use strict';
const test = require('node:test');
const assert = require('node:assert');
const { marketNews, earningsSoon } = require('../src/main/quickfeeds');

test('marketNews joins news and blogs, newest first, https only, one row per title', () => {
  const doc = {
    news: [
      { title: 'Older story', source: 'A', date: '2026-12-15 09:00:00', url: 'https://a.example/1', ticker: 'AAPL,MSFT' },
      { title: 'Newest story', source: 'B', date: '2026-12-16 10:00:00', url: 'https://b.example/2', ticker: 'NVDA' },
      { title: 'Plain http', source: 'C', date: '2026-12-16 11:00:00', url: 'http://c.example/3', ticker: '' },
      { title: 'newest STORY', source: 'D', date: '2026-12-16 09:00:00', url: 'https://d.example/4', ticker: '' },
    ],
    blogs: [{ title: 'A blog post', source: 'E', date: '2026-12-16 08:00:00', url: 'https://e.example/5', ticker: 'GLD' }],
  };
  const out = marketNews(doc, { limit: 10 });
  assert.deepStrictEqual(out.map(x => x.title), ['Newest story', 'A blog post', 'Older story']);
  assert.deepStrictEqual(out[2].tickers, ['AAPL', 'MSFT']);
  assert.deepStrictEqual(marketNews(null), []);
});

test('earningsSoon keeps the next days, S&P 500 then largest each day, and caps a busy day', () => {
  const now = Date.parse('2026-12-16T15:00:00Z');
  const up = [
    { t: 'SMALL', date: '2026-12-17', time: 'BMO', sp500: false, mcap_b: 20 },
    { t: 'MU', date: '2026-12-17', time: 'AMC', sp500: true, mcap_b: 875, name: 'Micron' },
    { t: 'ACN', date: '2026-12-17', time: 'BMO', sp500: true, mcap_b: 134 },
    { t: 'OLD', date: '2026-12-10', time: 'BMO', sp500: true, mcap_b: 500 },
    { t: 'FAR', date: '2027-01-20', time: 'BMO', sp500: true, mcap_b: 500 },
    { t: 'NKE', date: '2026-12-18', time: 'AMC', sp500: true, mcap_b: 90 },
  ];
  const out = earningsSoon({ upcoming: up }, now, { days: 7, limit: 30 });
  assert.deepStrictEqual(out.map(x => x.t), ['MU', 'ACN', 'SMALL', 'NKE']);
  assert.strictEqual(out[0].time, 'AMC');
  const many = Array.from({ length: 40 }, (_, i) => ({ t: 'T' + i, date: '2026-12-17', sp500: true, mcap_b: 100 - i }));
  assert.strictEqual(earningsSoon({ upcoming: many.concat(up) }, now, { days: 7, limit: 30 }).filter(x => x.date === '2026-12-17').length, 15);
});
