'use strict';
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const NT = require('../jh-news-tape.js');
const root = path.join(__dirname, '..');
const fx = (n) => JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures/news-tape', n), 'utf8'));

test('headlines come newest first with their companies and only web links', () => {
  const doc = fx('news.json');
  const rows = NT.rows(doc);
  assert.equal(rows.length, doc.news.length + doc.blogs.length);
  for (let i = 1; i < rows.length; i++) assert.ok(rows[i - 1].date >= rows[i].date);
  assert.ok(rows.some((r) => r.tickers.length > 1), 'a headline naming two companies keeps both');
  for (const r of rows) assert.ok(r.url === null || /^https?:\/\//.test(r.url));
  assert.equal(NT.safeUrl('javascript:alert(1)'), null);
  assert.equal(NT.safeUrl('https://example.com/a"b'), null);
});

test('filters by company, source, kind and words', () => {
  const rows = NT.rows(fx('news.json'));
  const top = NT.busiest(rows, 3);
  assert.ok(top.length && top[0].n >= top[top.length - 1].n);
  const only = NT.filter(rows, { ticker: top[0].ticker });
  assert.equal(only.length, top[0].n);
  const src = NT.sources(rows)[0];
  assert.equal(NT.filter(rows, { source: src.source }).length, src.n);
  assert.ok(NT.filter(rows, { kind: 'blogs' }).every((r) => r.kind === 'blogs'));
  const word = rows[0].title.split(' ')[0].toLowerCase();
  assert.ok(NT.filter(rows, { q: word }).length >= 1);
  assert.equal(NT.filter(rows, { q: 'zzzz-no-such-words' }).length, 0);
});

test('charts and tables draw from the real documents', () => {
  const doc = fx('news.json'), vel = fx('velocity.json'), g = fx('gdelt.json');
  const rows = NT.rows(doc);
  const hrs = NT.byHour(rows);
  assert.equal(hrs.reduce((s, h) => s + h.n, 0), rows.filter((r) => /^\d{4}-\d{2}-\d{2} \d{2}/.test(r.date)).length);
  assert.match(NT.hourSvg(hrs), /<svg[\s\S]*<rect/);
  const bars = NT.hbars(NT.busiest(rows, 10), (it) => it.ticker, (it) => it.n, { data: (it) => it.ticker });
  assert.match(bars, /data-nt-tk="/);
  const att = NT.attention(vel);
  assert.ok(att.length >= 5);
  for (let i = 1; i < att.length; i++) assert.ok(att[i - 1].z_score_30d >= att[i].z_score_30d);
  assert.match(NT.attentionTable(att), /<tbody>[\s\S]*<tr>/);
  assert.match(NT.toneHtml(g), /Most negative/);
  const tiles = NT.tilesHtml(doc, rows, vel, g);
  assert.match(tiles, /Headlines in the latest read/);
  assert.match(tiles, /Tone of world business news/);
  const tape = NT.tapeHtml(rows);
  assert.match(tape, /href="\/chart\.html\?s=/);
  assert.match(tape, /rel="noopener noreferrer"/);
  assert.doesNotMatch(tiles + tape + bars, /NaN|undefined|\[object Object\]/);
  assert.match(NT.statusHtml(doc, vel, g, Date.parse(doc.generated_at) + 3 * 36e5), /3 h old/);
});

test('the page carries its hosts and keeps its own order', () => {
  const html = fs.readFileSync(path.join(root, 'news-tape.html'), 'utf8');
  for (const id of ['nt-status', 'nt-tiles', 'nt-tape', 'nt-busy', 'nt-hours', 'nt-sources', 'nt-att-chart', 'nt-att-table', 'nt-tone', 'nt-q', 'nt-src']) assert.match(html, new RegExp('id="' + id + '"'), id);
  assert.match(html, /data-jh-own-order="1"/);
  assert.match(html, /jh-news-tape\.js\?v=/);
  assert.match(html, /name="jh-primary-engine" content="justhodl-finviz-news"/);
});
