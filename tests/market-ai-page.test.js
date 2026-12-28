'use strict';
// The top of ai.html: honest labels, S&P 500 first, one script, one daily document.
const fs = require('fs'), path = require('path'), assert = require('assert'), test = require('node:test');
const R = path.join(__dirname, '..'), js = fs.readFileSync(path.join(R, 'jh-market-ai.js'), 'utf8'), html = fs.readFileSync(path.join(R, 'ai.html'), 'utf8');
const py = fs.readFileSync(path.join(R, 'scripts/market_ai/daily.py'), 'utf8');
test('the predictions come before the older parts of the page', () => {
  const a = html.indexOf('id="mai"'), b = html.indexOf('id="older-ai"'), c = html.indexOf('id="plain"');
  assert.ok(a > 0 && a < b && b < c);
  assert.ok(fs.readFileSync(path.join(R, 'jh-ai-command.js'), 'utf8').includes('getElementById("older-ai") || main.firstChild'));
});
test('a prediction without an edge is published at its usual odds', () => {
  assert.match(py, /"odds": r4\(p if st != "none" else base\)/);
  assert.match(js, /No edge: usual odds/);
});
test('a published day is written once', () => {
  assert.match(py, /S\.put\(PCALLS % as_of, .*once=True\)/);
  assert.match(py, /S\.put\(CALLS % as_of, call, max_age=86400, once=True\)/);
});
test('S&P 500 is pinned first', () => assert.match(js, /sp\.concat\(rest\)/));
test('it asks only for its own two documents', () => {
  assert.deepEqual([...js.matchAll(/'(data\/[^']+)'/g)].map(m => m[1]), ['data/market-ai.json', 'data/market-ai/history.json']);
  assert.ok(!/method:\s*['"]POST/.test(js));
});
test('the older read keeps its own place below, under its own name', () => {
  const ev = fs.readFileSync(path.join(R, 'jh-ev-record.js'), 'utf8');
  assert.match(ev, /E\.add\('ai\.html', \{ before: '#plain'/);
  assert.match(ev, /The older market read was right/);
});
test('its misses, its trial ways and the notes are drawn, and no note text can reach the page', () => {
  for (const id of ['mai-miss', 'mai-hit', 'mai-ways', 'mai-like', 'mai-held']) assert.ok(js.includes('id="' + id + '"'), id);
  assert.match(js, /names\(\); years\(\); wrong\(\); notes\(\);/);
  const doc = py.slice(py.indexOf('notes_doc = {"ok": mine > 0'), py.indexOf('log("notes: %s'));
  assert.ok(doc.length > 100 && !/"text"|\bns\[|"rules": kept\["rules"\]/.test(doc));
  assert.match(py, /log\("notes left out today:", type\(ex\)\.__name__\)/);
});
